using System.Runtime.CompilerServices;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class NodeSession<TNode>
{
    private Task? _inputAcquisition;
    private Exception? _inputAcquisitionFailure;
    private int _acquisitionGroups;

    /// <summary>Completion of endpoint-owned shared/polled input acquisition, including group cleanup.
    /// Observe failures here or through StopAsync. Per-item stream fallback failures are observed through StopAsync.</summary>
    public Task InputCompletion { get { lock (_gate) return _inputAcquisition ?? Task.CompletedTask; } }

    /// <summary>Active shared subscription or polling groups. Item count is exposed separately by ActiveSubscriptionCount.</summary>
    public int ActiveAcquisitionGroupCount => Volatile.Read(ref _acquisitionGroups);

    private bool FailInputPlan(Exception error, long? generation = null, TaskCompletionSource<Exception>? callbackFailure = null)
    {
        long obsolete;
        lock (_gate)
        {
            // Check under the same lock used to change access generations. Checking first and
            // faulting later could let an old transfer revoke access to an already recovered session.
            if (_stopping) return true; // Preserve non-cancellation failures during terminal shutdown.
            if (generation is long expected && expected != _generation) return false;
            if (_inputAcquisitionFailure is not null) return true;
            _inputAcquisitionFailure = error;
            callbackFailure?.TrySetResult(error);
            obsolete = _generation;
            // Revoke decisions before possibly slow cancellation/cleanup. Fatal contract/decode failures
            // are not communication retries; only a new endpoint lifetime can restart this plan.
            SetConnectionState(ConnectionState.Offline);
            _ready.TrySetException(error);
        }
        InvalidateInputs(obsolete);
        return true;
    }

    private async Task AcquireInputsAsync(Task opening)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        // Start admits this retained task immediately. First opening failures belong to readiness;
        // no native group was acquired, but CloseAsync still joins this composition owner.
        try { await opening.ConfigureAwait(false); } catch { return; }
        var inputs = _inputs.Values.Where(input => input.Shared).ToArray();
        if (!ReserveInputPlan(inputs.Length)) return;
        Exception? failure = null;
        try
        {
            foreach (var input in inputs) input.Start();
            while (!_stop.IsCancellationRequested)
            {
                try { await WaitForReadyAsync(_stop.Token).ConfigureAwait(false); }
                catch (OperationCanceledException) when (_stop.IsCancellationRequested) { return; }
                catch (ObjectDisposedException) when (Volatile.Read(ref _stopping)) { return; }
                long generation;
                Task changed;
                NodeOperationLimits limits;
                lock (_gate) { generation = _generation; changed = _generationChanged.Task; limits = _effectiveLimits; }
                if (!((ISignalGeneration)this).IsCurrent(generation)) continue;
                foreach (var input in inputs) input.SetEffectiveInterval(null, generation);
                using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
                var ended = NewGate();
                Task cancellation = CancelStreamOnChangeAsync(changed, ended.Task, lifetime);
                try
                {
                    // Identifiers, type partitions and callbacks are resolved once per connection generation.
                    // Compile both paths before starting either: a planning error must not orphan a started group.
                    var subscriptions = inputs.Where(input => !input.Polling).GroupBy(input => input.Interval)
                        .SelectMany(group => group.Chunk(limits.SubscriptionItems)
                            .Select(batch => (Batch: batch, group.Key))).ToArray();
                    var polls = inputs.Where(input => input.Polling).GroupBy(input => (input.Interval, input.ValueType))
                        .SelectMany(group =>
                        {
                            int count = (int)Math.Min(limits.ReadNodes,
                                _options.MaximumOutstandingBytes / group.Max(input => input.ReadReservationBytes));
                            if (count == 0) throw new InvalidOperationException("Polling cannot reserve one input response within MaximumOutstandingBytes. Increase the budget or narrow maximumValueBytes.");
                            return group.Chunk(count).Select(batch => (Batch: batch[0].CreatePollBatch(batch), group.Key.Interval));
                        }).ToArray();
                    await Task.WhenAll(subscriptions.Select(group => RunSubscriptionAsync(group.Batch, group.Key, generation, limits.ValueBytes, lifetime))
                        .Concat(polls.Select(group => RunPollAsync(group.Batch, group.Interval, generation, limits.ValueBytes, lifetime))))
                        .ConfigureAwait(false);
                }
                finally { ended.TrySetResult(); await cancellation.ConfigureAwait(false); }
                if (!_stop.IsCancellationRequested && ((ISignalGeneration)this).IsCurrent(generation))
                    throw new InvalidDataException("Native acquisition ended before its connection lifetime.");
            }
        }
        catch (Exception error) { failure = error; FailInputPlan(error); throw; }
        finally
        {
            foreach (var input in inputs) input.Complete(failure);
            ReleaseInputPlan(inputs.Length);
        }
    }

    private async Task RunSubscriptionAsync(IBoundInput[] inputs, TimeSpan interval, long generation,
        int valueBytes, CancellationTokenSource lifetime)
    {
        // Never call the provider under composition/ownership locks or a caller's UI context.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        INodeSubscription<TNode>? subscription = null;
        Exception? operationError = null;
        var invalid = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        int accepting = 1;
        Interlocked.Increment(ref _acquisitionGroups);
        try
        {
            lifetime.Token.ThrowIfCancellationRequested();
            subscription = ((INodeSubscriptionTransport<TNode>)_transport).CreateSubscription(interval)
                ?? throw new InvalidDataException("Provider returned no native subscription.");
            Func<bool> isAccepting = () => Volatile.Read(ref accepting) != 0 && !lifetime.IsCancellationRequested
                && ((ISignalGeneration)this).IsCurrent(generation);
            Action<Exception> fail = error =>
            {
                if (Interlocked.Exchange(ref accepting, 0) == 0) return;
                FailInputPlan(error, generation, invalid);
            };
            foreach (var input in inputs) input.Enroll(subscription, generation, valueBytes, isAccepting, fail);
            var run = subscription.RunAsync(interval =>
            {
                if (!isAccepting()) return;
                if (interval <= TimeSpan.Zero) { fail(new InvalidDataException("Invalid revised native sampling interval.")); return; }
                foreach (var input in inputs) input.SetEffectiveInterval(interval, generation);
            }, lifetime.Token);
            await Task.WhenAny(run, invalid.Task).ConfigureAwait(false);
            if (invalid.Task.IsCompleted)
            {
                // Invalid provider callbacks never escape onto a vendor SDK thread. Cancel and join before surfacing.
                var cancel = lifetime.CancelAsync();
                Exception cause = await invalid.Task.ConfigureAwait(false);
                try { await run.ConfigureAwait(false); }
                catch (OperationCanceledException) when (lifetime.IsCancellationRequested) { }
                catch (Exception error) { cause = new AggregateException(cause, error); }
                try { await cancel.ConfigureAwait(false); }
                catch (Exception error) { cause = new AggregateException(cause, error); }
                operationError = cause;
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(cause).Throw();
            }
            await run.ConfigureAwait(false);
            if (!lifetime.IsCancellationRequested) throw new InvalidDataException("Native subscription ended unexpectedly.");
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested && !invalid.Task.IsCompleted) { }
        catch (Exception error)
        {
            if (!FailInputPlan(error, generation) && !invalid.Task.IsCompleted) return;
            // The run can finish concurrently with the callback that revoked this generation.
            operationError ??= invalid.Task.IsCompletedSuccessfully && !ReferenceEquals(error, invalid.Task.Result)
                ? new AggregateException(invalid.Task.Result, error)
                : error;
            try { await lifetime.CancelAsync().ConfigureAwait(false); }
            catch (Exception cancellationError) { throw operationError = new AggregateException(operationError, cancellationError); }
            if (!ReferenceEquals(operationError, error))
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(operationError).Throw();
            throw;
        }
        finally
        {
            Interlocked.Exchange(ref accepting, 0);
            try { if (subscription is not null) await subscription.DisposeAsync().ConfigureAwait(false); }
            catch (Exception error)
            {
                FailInputPlan(error);
                Exception cause = operationError is null ? error : new AggregateException(operationError, error);
                try { await lifetime.CancelAsync().ConfigureAwait(false); }
                catch (Exception cancellationError) { cause = new AggregateException(cause, cancellationError); }
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(cause).Throw();
            }
            finally { Interlocked.Decrement(ref _acquisitionGroups); }
        }
    }

    private async Task RunPollAsync(IPollBatch batch, TimeSpan interval, long generation,
        int valueBytes, CancellationTokenSource lifetime)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        Interlocked.Increment(ref _acquisitionGroups);
        try
        {
            while (!lifetime.IsCancellationRequested)
            {
                await _dispatch.WaitAsync(lifetime.Token).ConfigureAwait(false);
                try
                {
                    lifetime.Token.ThrowIfCancellationRequested();
                    if (!((ISignalGeneration)this).IsCurrent(generation)) return;
                    await batch.ReadAsync(this, generation, valueBytes, lifetime.Token).ConfigureAwait(false);
                }
                finally { _dispatch.Release(); }
                // Fixed delay prevents catch-up bursts; this is off-cycle acquisition, not a control scheduler.
                await Task.Delay(interval, lifetime.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested) { }
        catch (Exception error)
        {
            if (!FailInputPlan(error, generation)) return;
            try { await lifetime.CancelAsync().ConfigureAwait(false); }
            catch (Exception cancellationError) { throw new AggregateException(error, cancellationError); }
            throw;
        }
        finally { Interlocked.Decrement(ref _acquisitionGroups); }
    }

    private interface IPollBatch
    {
        Task ReadAsync(NodeSession<TNode> owner, long generation, int valueBytes, CancellationToken token);
    }

    private sealed class PollBatch<T>(BoundInput<T>[] inputs) : IPollBatch
    {
        private readonly TNode[] _nodes = inputs.Select(input => input.Node).ToArray();
        public async Task ReadAsync(NodeSession<TNode> owner, long generation, int valueBytes, CancellationToken token)
        {
            foreach (var input in inputs) input.SetEffectiveInterval(input.Interval, generation);
            long reservation = checked(inputs.Sum(input => (long)Math.Min(input.PayloadBound, valueBytes))
                + (long)inputs.Length * (Unsafe.SizeOf<SignalSample<T>>() + Unsafe.SizeOf<TNode>()));
            if (!owner._requestBytes.TryReserve(reservation)) return; // Resource pressure does not refresh age or kill acquisition.
            try
            {
                var samples = await owner._transport.ReadAsync<T>(_nodes, token).ConfigureAwait(false);
                if (token.IsCancellationRequested || !((ISignalGeneration)owner).IsCurrent(generation)) return;
                if (samples is null || samples.Length != inputs.Length) throw new InvalidDataException("Native read result count differs from enrolled inputs.");
                // Validate the whole response before publishing any of this batch. Independent tags are not an atomic image.
                for (int i = 0; i < samples.Length; i++) { ValidateSample(samples[i]); ValidateValueSize(samples[i], Math.Min(inputs[i].PayloadBound, valueBytes)); }
                if (token.IsCancellationRequested || !((ISignalGeneration)owner).IsCurrent(generation)) return;
                for (int i = 0; i < samples.Length; i++) inputs[i].Signal.PublishOwned(samples[i], generation);
            }
            finally { owner._requestBytes.Release(reservation); }
        }
    }

    private bool ReserveInputPlan(int items)
    {
        lock (_gate)
        {
            if (_stopping) return false;
            if (items > _maximumSubscriptions - _subscriptions) throw new InvalidOperationException("Native input capacity reached.");
            _subscriptions += items; _managedSubscriptions += items;
            if (_active++ == 0) _drained = NewGate();
            return true;
        }
    }

    private void ReleaseInputPlan(int items)
    {
        lock (_gate)
        {
            _subscriptions -= items; _managedSubscriptions -= items;
            if (--_active == 0) _drained!.TrySetResult();
        }
    }

    private static void ValidateValueSize<T>(SignalSample<T> sample, int limit)
    {
        if (sample.HasValue) ValidateValueSize(sample.Value, limit);
    }

    private static void ValidateValueSize<T>(T value, int limit)
    {
        PayloadSize<T>.Validate(value, limit);
    }
}
