#nullable enable
using System;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Concurrent;

namespace RegWeave.Examples.Infrastructure;

internal sealed class SingleThreadNativeExecutor : IDisposable
{
    private readonly BlockingCollection<WorkItem> _queue;
    private readonly object _admissionGate = new();
    private readonly Thread _thread;
    private int _threadId;
    private int _disposed;

    public SingleThreadNativeExecutor(string name, int capacity = 128)
    {
        _queue = new(new ConcurrentQueue<WorkItem>(), capacity);
        _thread = new Thread(Loop)
        {
            IsBackground = true,
            Name = name
        };
        _thread.Start();
    }

    public bool TryExecute<T>(Func<T> action, out T result)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Environment.CurrentManagedThreadId == Volatile.Read(ref _threadId))
        {
            result = action();
            return true;
        }

        var work = new WorkItem(() => action()!);
        lock (_admissionGate)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            if (!_queue.TryAdd(work))
            {
                result = default!;
                return false;
            }
        }
        result = (T)work.Completion.GetAwaiter().GetResult()!;
        return true;
    }

    private void Loop()
    {
        Volatile.Write(ref _threadId, Environment.CurrentManagedThreadId);
        try
        {
            foreach (var work in _queue.GetConsumingEnumerable())
            {
                try
                {
                    if (Volatile.Read(ref _disposed) != 0) work.Fail(new ObjectDisposedException(nameof(SingleThreadNativeExecutor)));
                    else work.Complete(work.Action());
                }
                catch (Exception ex) { work.Fail(ex); }
            }
        }
        finally
        {
            // A blocked native frame keeps its queue alive until actual thread exit.
            lock (_admissionGate) _queue.Dispose();
        }
    }

    public void Dispose()
    {
        lock (_admissionGate)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _queue.CompleteAdding();
            while (_queue.TryTake(out var work)) work.Fail(new ObjectDisposedException(nameof(SingleThreadNativeExecutor)));
        }
        if (Environment.CurrentManagedThreadId != Volatile.Read(ref _threadId))
            _thread.Join(TimeSpan.FromSeconds(2));
    }

    private sealed class WorkItem
    {
        private readonly TaskCompletionSource<object?> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public WorkItem(Func<object?> action) => Action = action;
        public Func<object?> Action { get; }
        public Task<object?> Completion => _tcs.Task;
        public void Complete(object? result) => _tcs.TrySetResult(result);
        public void Fail(Exception ex) => _tcs.TrySetException(ex);
    }
}
