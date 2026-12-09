using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Coflnet.Sky.Auctions.Services;

/// <summary>The object storage calls of <see cref="MultipartUploadStream"/>.</summary>
public interface IExportBlobTarget
{
    /// <summary>Starts a multipart upload and returns its id.</summary>
    Task<string> StartMultipartAsync(string key, string contentType, string contentDisposition, CancellationToken ct);
    /// <summary>Uploads one part (numbered from 1) and returns its ETag.</summary>
    Task<string> UploadPartAsync(string key, string uploadId, int partNumber, byte[] data, int length, CancellationToken ct);
    /// <summary>Completes the upload from its parts.</summary>
    Task CompleteMultipartAsync(string key, string uploadId, IReadOnlyList<KeyValuePair<int, string>> parts, CancellationToken ct);
    /// <summary>Drops an unfinished upload and its parts.</summary>
    Task AbortMultipartAsync(string key, string uploadId, CancellationToken ct);
    /// <summary>Writes a small object in one request.</summary>
    Task PutAsync(string key, byte[] data, int length, string contentType, string contentDisposition, CancellationToken ct);
}

/// <summary>
/// Write-only stream that uploads to object storage as it is written, holding one part in memory.
/// Every part but the last has exactly <see cref="PartSize"/> bytes (Cloudflare R2 requires equal part sizes).
/// Output smaller than one part is written with a single put. Nothing becomes visible before <see cref="CompleteAsync"/>;
/// disposing without completing aborts the upload.
/// </summary>
public sealed class MultipartUploadStream : Stream
{
    /// <summary>Smallest part S3 accepts for any part but the last.</summary>
    public const int MinPartSize = 5 * 1024 * 1024;

    private readonly IExportBlobTarget target;
    private readonly string key;
    private readonly string contentType;
    private readonly string contentDisposition;
    private readonly CancellationToken ct;
    private readonly byte[] buffer;
    private readonly List<KeyValuePair<int, string>> parts = new();
    private int filled;
    private string uploadId;
    private long written;
    private bool completed;
    private bool aborted;

    public MultipartUploadStream(IExportBlobTarget target, string key, string contentType, string contentDisposition, int partSize, CancellationToken ct)
    {
        if (partSize < MinPartSize)
            throw new ArgumentOutOfRangeException(nameof(partSize), partSize, $"Parts must have at least {MinPartSize} bytes");
        this.target = target ?? throw new ArgumentNullException(nameof(target));
        this.key = key;
        this.contentType = contentType;
        this.contentDisposition = contentDisposition;
        this.ct = ct;
        buffer = new byte[partSize];
    }

    /// <summary>Size of every part but the last.</summary>
    public int PartSize => buffer.Length;

    /// <summary>Parts uploaded so far.</summary>
    public int PartsUploaded => parts.Count;

    /// <summary>Bytes written so far.</summary>
    public long BytesWritten => written;

    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => !completed && !aborted;
    public override long Length => written;
    public override long Position { get => written; set => throw new NotSupportedException(); }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();

    /// <summary>Parts are only uploaded when full; flushing does not upload a short part.</summary>
    public override void Flush() { }
    public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public override void Write(byte[] data, int offset, int count)
        => WriteAsync(data.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();

    public override Task WriteAsync(byte[] data, int offset, int count, CancellationToken cancellationToken)
        => WriteAsync(data.AsMemory(offset, count), cancellationToken).AsTask();

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        if (!CanWrite)
            throw new ObjectDisposedException(nameof(MultipartUploadStream), "The upload is already completed or aborted");
        while (data.Length > 0)
        {
            var take = Math.Min(data.Length, buffer.Length - filled);
            data.Span.Slice(0, take).CopyTo(buffer.AsSpan(filled));
            filled += take;
            written += take;
            data = data.Slice(take);
            if (filled == buffer.Length)
                await UploadBufferAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Uploads what is left and makes the object visible.</summary>
    public async Task CompleteAsync()
    {
        if (completed)
            return;
        if (aborted)
            throw new InvalidOperationException("The upload was aborted");
        try
        {
            if (uploadId == null)
            {
                // nothing uploaded yet: one put (also for an empty file)
                await target.PutAsync(key, buffer, filled, contentType, contentDisposition, ct).ConfigureAwait(false);
            }
            else
            {
                if (filled > 0)
                    await UploadBufferAsync().ConfigureAwait(false);
                await target.CompleteMultipartAsync(key, uploadId, parts, ct).ConfigureAwait(false);
            }
            completed = true;
        }
        catch
        {
            await AbortAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Drops the upload; safe to call more than once and after a failure. Best effort: a failing abort is swallowed so it can not hide
    /// the error that caused it (the bucket drops unfinished uploads on its own after some days).
    /// </summary>
    public async Task AbortAsync()
    {
        if (completed || aborted)
            return;
        aborted = true;
        if (uploadId == null)
            return;
        try
        {
            // not with the job's token: an aborted job must still release its parts
            await target.AbortMultipartAsync(key, uploadId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            AbortFailed = true;
        }
    }

    /// <summary>True when <see cref="AbortAsync"/> could not drop the started upload.</summary>
    public bool AbortFailed { get; private set; }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await AbortAsync().ConfigureAwait(false);
        }
        finally
        {
            await base.DisposeAsync().ConfigureAwait(false);
        }
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && !completed && !aborted)
            AbortAsync().GetAwaiter().GetResult();
        base.Dispose(disposing);
    }

    private async Task UploadBufferAsync()
    {
        uploadId ??= await target.StartMultipartAsync(key, contentType, contentDisposition, ct).ConfigureAwait(false);
        var number = parts.Count + 1;
        var etag = await target.UploadPartAsync(key, uploadId, number, buffer, filled, ct).ConfigureAwait(false);
        parts.Add(new KeyValuePair<int, string>(number, etag));
        filled = 0;
    }
}
