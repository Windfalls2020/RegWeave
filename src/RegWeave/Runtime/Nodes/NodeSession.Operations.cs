using System.Runtime.CompilerServices;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class NodeSession<TNode>
{
    /// <summary>Submit one typed operation through an adapter implementing INodeOperationTransport.</summary>
    /// <param name="operation">Immutable, normalized operation identifier.</param>
    /// <param name="request">Typed request. Custom reference-bearing values and arrays require a snapshot function.</param>
    /// <param name="responseTimeout">Time from physical dispatch admission until cancellation is requested.
    /// Valid from one millisecond through Int32.MaxValue milliseconds. Actual exchange ownership lasts until the adapter returns.</param>
    /// <param name="maximumReplyBytes">Optional retained reply budget below the session's current value limit.</param>
    /// <param name="snapshot">Produces a detached immutable request without increasing its retained storage.</param>
    /// <param name="cancellationToken">Cancels admission before dispatch. Use Completion.WaitAsync to bound a caller wait.</param>
    public NodeOperationReceipt<TReply> SubmitOperation<TRequest, TReply>(TNode operation, TRequest request,
        TimeSpan responseTimeout, int? maximumReplyBytes = null, Func<TRequest, TRequest>? snapshot = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(operation);
        if (_transport is not INodeOperationTransport<TNode> provider)
            throw new NotSupportedException("Native typed operations are not supported by this transport.");
        if (responseTimeout.TotalMilliseconds is < 1 or > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(responseTimeout));
        if (snapshot is null && typeof(TRequest) != typeof(string) && RuntimeHelpers.IsReferenceOrContainsReferences<TRequest>())
            throw new ArgumentException("Reference-bearing requests require a detached immutable snapshot function.", nameof(snapshot));

        NodeOperationReceipt<TReply> receipt;
        int valueLimit;
        lock (_gate)
        {
            RequireRequestAccess();
            receipt = new(EndpointInstanceId, _generation);
            if (cancellationToken.IsCancellationRequested)
                return CompleteBeforeDispatch(receipt, IoResult.Cancelled("Native operation canceled before dispatch."));
            if (!TryReserveRequest())
                return CompleteBeforeDispatch(receipt, new(IoStatus.Busy, Message: "Native request limit reached."));
            valueLimit = _effectiveLimits.ValueBytes;
        }

        long reservedBytes = 0;
        try
        {
            int replyLimit = maximumReplyBytes ?? valueLimit;
            if (replyLimit <= 0 || replyLimit > valueLimit)
                throw new ArgumentOutOfRangeException(nameof(maximumReplyBytes));
            replyLimit = PayloadSize<TReply>.Bound(replyLimit);
            long requestBytes = PayloadSize<TRequest>.Validate(request, valueLimit);
            long totalBytes = checked(requestBytes + replyLimit + Unsafe.SizeOf<TRequest>() +
                Unsafe.SizeOf<TNode>() + Unsafe.SizeOf<NodeOperationResult<TReply>>());
            if (!_requestBytes.TryReserve(totalBytes))
            {
                CompleteBeforeDispatch(receipt, new(IoStatus.Busy, Message: "Native request payload budget reached."));
                Release();
                return receipt;
            }
            reservedBytes = totalBytes;
            TRequest detached = snapshot is null ? request : snapshot(request);
            if (PayloadSize<TRequest>.Validate(detached, valueLimit) > requestBytes)
                throw new InvalidDataException("Snapshot must not increase retained payload storage.");
            receipt.Completion = InvokeOperationAsync(provider, operation, detached, receipt, responseTimeout,
                cancellationToken, replyLimit, reservedBytes);
            return receipt;
        }
        catch
        {
            _requestBytes.Release(reservedBytes);
            Release();
            throw;
        }
    }

    private async Task<NodeOperationResult<TReply>> InvokeOperationAsync<TRequest, TReply>(
        INodeOperationTransport<TNode> provider, TNode operation, TRequest request, NodeOperationReceipt<TReply> receipt,
        TimeSpan responseTimeout, CancellationToken admissionToken, int replyLimit, long reservedBytes)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        bool entered = false;
        try
        {
            using (var admission = CancellationTokenSource.CreateLinkedTokenSource(admissionToken, _stop.Token))
                await _dispatch.WaitAsync(admission.Token).ConfigureAwait(false);
            entered = true;
            lock (_gate)
            {
                admissionToken.ThrowIfCancellationRequested();
                _stop.Token.ThrowIfCancellationRequested();
                if (!_open || _generation != receipt.SessionGeneration)
                    return new(NodeOperationOutcome.NotDispatched, IoResult.Cancelled("Native operation belongs to an invalidated connection."));
                receipt.MarkDispatched();
            }

            using var deadline = new CancellationTokenSource();
            using var execution = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token, deadline.Token);
            // Own the timer so a provider's throwing cancellation callback cannot escape on its thread.
            await using var deadlineTimer = _options.TimeProvider.CreateTimer(_ =>
            {
                try { deadline.Cancel(); }
                catch (AggregateException) { Interlocked.Increment(ref _operationCancellationCallbackFailures); }
            }, null, responseTimeout, Timeout.InfiniteTimeSpan);
            NodeOperationResult<TReply> result;
            try
            {
                result = await provider.InvokeAsync<TRequest, TReply>(
                    operation, request, receipt.OperationId, replyLimit, execution.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested)
            {
                return new(NodeOperationOutcome.DeliveryUncertain, IoResult.Timeout("Native operation response deadline expired."));
            }
            catch (TimeoutException)
            {
                return new(NodeOperationOutcome.DeliveryUncertain, IoResult.Timeout("Native operation response deadline expired."));
            }

            if (!Enum.IsDefined(result.Outcome) || !Enum.IsDefined(result.Result.Status) ||
                result.Result.UnitsTransferred < 0 || result.HasReply != result.Result.IsSuccess)
                return new(NodeOperationOutcome.DeliveryUncertain, IoResult.ProtocolError(message: "Inconsistent native operation outcome."));
            if (!result.HasReply) return new(result.Outcome, result.Result);

            // A correlated reply remains evidence about the original exchange even after reconnection.
            try { PayloadSize<TReply>.Validate(result.Reply!, replyLimit); }
            catch (InvalidDataException)
            {
                return new(NodeOperationOutcome.DeliveryUncertain, IoResult.ProtocolError(message: "Native operation reply exceeded its payload budget."));
            }
            return result;
        }
        catch (OperationCanceledException)
        {
            return OperationFailure(receipt, IoResult.Cancelled("Native operation canceled."));
        }
        catch (Exception error)
        {
            return OperationFailure(receipt, IoResult.Failed($"Native operation failed ({error.GetType().Name})."));
        }
        finally
        {
            if (entered) _dispatch.Release();
            _requestBytes.Release(reservedBytes);
            Release();
        }
    }

    private static NodeOperationResult<TReply> OperationFailure<TReply>(NodeOperationReceipt<TReply> receipt, IoResult error)
        => new(receipt.DispatchStarted ? NodeOperationOutcome.DeliveryUncertain : NodeOperationOutcome.NotDispatched, error);

    private static NodeOperationReceipt<TReply> CompleteBeforeDispatch<TReply>(NodeOperationReceipt<TReply> receipt, IoResult error)
    {
        receipt.Completion = Task.FromResult(new NodeOperationResult<TReply>(NodeOperationOutcome.NotDispatched, error));
        return receipt;
    }
}
