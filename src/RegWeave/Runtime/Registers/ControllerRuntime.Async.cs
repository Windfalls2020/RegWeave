using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    private int _outstandingCommands;
    private long _rejectedCommands;
    /// <summary>Outstanding Command Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public int OutstandingCommandCount => Volatile.Read(ref _outstandingCommands);
    /// <summary>Rejected Command Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public long RejectedCommandCount => Interlocked.Read(ref _rejectedCommands);

    private bool TryReserveCommand()
    {
        int count = Volatile.Read(ref _outstandingCommands);
        while (count < _options.MaxOutstandingCommands)
        {
            int actual = Interlocked.CompareExchange(ref _outstandingCommands, count + 1, count);
            if (actual == count) return true;
            count = actual;
        }
        Interlocked.Increment(ref _rejectedCommands);
        return false;
    }

    // Factories execute only after admission, including source-buffer copies for synchronous calls.
    private T CreateAdmittedCommand<T>(Func<T> create) where T : RuntimeCommandBase
    {
        if (!TryReserveCommand()) throw new IOException("Outstanding register command limit reached; operation was not submitted.");
        try { var command = create(); command.Admit(this); return command; }
        catch { Interlocked.Decrement(ref _outstandingCommands); throw; }
    }

    private T CreateAdmittedCommand<T>(ReadOnlySpan<byte> source, Func<byte[], T> create) where T : RuntimeCommandBase
    {
        if (!TryReserveCommand()) throw new IOException("Outstanding register command limit reached; operation was not submitted.");
        try { var command = create(source.ToArray()); command.Admit(this); return command; }
        catch { Interlocked.Decrement(ref _outstandingCommands); throw; }
    }

    // Common bounded admission/caller waiting for explicit async reads and commits.
    // The caller deadline never releases command-owned buffers or the native transport frame.
    private async Task<IoResult> SubmitAsync(RuntimeCommandBase command, CancellationToken callerToken,
        Action<CancellationToken> assignToken)
    {
        CancellationToken runToken;
        lock (_lifecycleGate)
        {
            if (_disposed != 0 || _stopRequested != 0 || _worker is not { IsAlive: true } || _runCts is null)
            {
                var rejected = IoResult.Cancelled("Runtime is not accepting operations.");
                command.TryCancelPending(rejected); return rejected;
            }
            runToken = _runCts.Token;
        }
        if (!TryReserveCommand())
        {
            var busy = new IoResult(IoStatus.Busy, Message: "Outstanding register command limit reached; operation was not submitted.");
            command.TryCancelPending(busy);
            return busy;
        }
        command.Admit(this);
        bool queued = false;
        try
        {
            command.Prepare();
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(runToken, callerToken);
            deadline.CancelAfter(_options.DirectOperationTimeout);
            assignToken(deadline.Token);
            try
            {
                if (Environment.CurrentManagedThreadId == Volatile.Read(ref _workerThreadId))
                    throw new InvalidOperationException("Submit async operations from an application thread, outside transport callbacks.");
                Interlocked.Increment(ref _waitingCommands);
                try
                {
                    while (!queued)
                    {
                        deadline.Token.ThrowIfCancellationRequested();
                        if (!await _commands.Writer.WaitToWriteAsync(deadline.Token).ConfigureAwait(false))
                            throw new OperationCanceledException(runToken);
                        lock (_lifecycleGate)
                        {
                            deadline.Token.ThrowIfCancellationRequested();
                            if (_disposed != 0 || _stopRequested != 0 || _runCts is null || _runCts.Token != runToken)
                                throw new OperationCanceledException(runToken);
                            queued = _commands.Writer.TryWrite(command);
                            if (queued)
                            { UpdateMaximum(ref _queueHighWaterMark, _commands.Reader.Count); _workAvailable.Set(); }
                        }
                    }
                }
                finally { Interlocked.Decrement(ref _waitingCommands); }
                await command.Completion.WaitAsync(deadline.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                var reason = callerToken.IsCancellationRequested || runToken.IsCancellationRequested || Volatile.Read(ref _stopRequested) != 0
                    ? IoResult.Cancelled("Operation waiting was cancelled.") : IoResult.Timeout("Operation caller deadline elapsed.");
                command.TryCancelPending(reason);
                if (reason.Status == IoStatus.Timeout) RecordDirectTimeout(command.ExecutionStarted);
                return command.Completion.IsCompleted ? command.Result : reason;
            }
            catch
            { command.TryCancelPending(IoResult.Cancelled("Operation submission rejected.")); throw; }
            return command.Result;
        }
        catch
        {
            command.TryCancelPending(IoResult.Cancelled("Operation preparation rejected."));
            throw;
        }
        finally
        {
            // Queued entries retain their reservation and payload until the worker removes them.
            if (!queued) command.Retire();
        }
    }
}

