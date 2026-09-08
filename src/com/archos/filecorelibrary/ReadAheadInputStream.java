// Copyright 2025 Courville Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.archos.filecorelibrary;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Read-ahead prefetching wrapper for slow network InputStreams (e.g. SMB).
 * <p>
 * A single daemon thread keeps reading ahead from the underlying stream into a
 * bounded queue of fixed-size chunks, decoupling the network read cadence from
 * the consumer's bursty drain pattern. Without this, a consumer that pauses
 * (e.g. a demuxer whose downstream queue is full) stalls the network stream
 * entirely; when it resumes, throughput restarts cold after the radio/link has
 * gone idle, which on Wi-Fi can be far below the sustained transfer rate.
 * <p>
 * The prefetcher stops when the read-ahead window is full (back-pressure) and
 * resumes automatically as the consumer drains. All errors from the underlying
 * stream are stored and rethrown to the consumer in stream order.
 * <p>
 * Seeks within the prefetched window are served by draining buffered bytes;
 * seeks beyond the window throw {@link IOException} so the caller can reopen
 * the source at the requested offset (see StreamOverHttp "Illegal seek").
 */
public class ReadAheadInputStream extends InputStream {


    /** Size of a single prefetch chunk; matches the negotiated SMB read size for efficiency. */
    private static final int CHUNK_SIZE = 1024 * 1024;

    /** Maximum number of queued chunks. Window = CHUNK_SIZE * MAX_QUEUE_CHUNKS bytes. */
    private static final int MAX_QUEUE_CHUNKS = 16; // 16MB

    private final InputStream mIn;
    private final Deque<Chunk> mQueue = new ArrayDeque<>();
    private final Object mLock = new Object();

    private Thread mThread;
    private Chunk mCurrent;

    private IOException mPendingError;
    private boolean mEof;
    private boolean mClosed;

    private static final class Chunk {
        final byte[] data;
        final int length;
        int consumed;

        Chunk(byte[] data, int length) {
            this.data = data;
            this.length = length;
        }

        int remaining() {
            return length - consumed;
        }
    }

    public ReadAheadInputStream(InputStream in, String threadName) throws IOException {
        this(in, threadName, 0L);
    }

    /**
     * The underlying stream is positioned at {@code skipOffset} BEFORE the prefetch
     * thread starts (for SMB, {@code SmbFileInputStream.skip} is a pointer move
     * with no I/O, so seeking far into huge files stays cheap).
     */
    public ReadAheadInputStream(InputStream in, String threadName, long skipOffset) throws IOException {
        mIn = in;
        long skipped = 0;
        while (skipped < skipOffset) {
            long n = mIn.skip(skipOffset - skipped);
            if (n <= 0) {
                break;
            }
            skipped += n;
        }
        if (skipped < skipOffset) {
            mIn.close();
            throw new IOException("cannot skip to offset " + skipOffset + ", stopped at " + skipped);
        }
        mThread = new Thread(this::prefetchLoop, threadName);
        mThread.setDaemon(true);
        mThread.start();
    }

    private void prefetchLoop() {
        try {
            while (true) {
                byte[] buf = new byte[CHUNK_SIZE];
                int total = 0;
                // Fill one chunk; a partial chunk is finished on short read/EOF.
                while (total < CHUNK_SIZE) {
                    int n = mIn.read(buf, total, CHUNK_SIZE - total);
                    if (n < 0) {
                        mEof = true;
                        break;
                    }
                    total += n;
                }
                Chunk c = (total > 0) ? new Chunk(buf, total) : null;
                synchronized (mLock) {
                    if (total == 0) {
                        mEof = true;
                    }
                    if (c != null) {
                        mQueue.addLast(c);
                    }
                    // Back-pressure: wait until the consumer frees space in the window.
                    while (!mEof && !mClosed && mQueue.size() >= MAX_QUEUE_CHUNKS) {
                        mLock.notifyAll();
                        mLock.wait();
                    }
                    mLock.notifyAll();
                }
                if (mEof || c == null) {
                    return;
                }
            }
        } catch (java.io.InterruptedIOException iioe) {
            /* close()/seek-beyond-window interrupts the prefetch thread mid-
             * read; jcifs surfaces that as InterruptedIOException (an
             * IOException). NEVER store it as a read error: a consumer that
             * races close() could otherwise see a phantom failure. The
             * mClosed flag (checked first in read()) terminates consumers. */
            synchronized (mLock) {
                mLock.notifyAll();
            }
        } catch (IOException e) {
            synchronized (mLock) {
                mPendingError = e;
                mLock.notifyAll();
            }
        } catch (InterruptedException e) {
            // close() or seek-beyond-window requested: exit quietly
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            /* Catch-all (review finding: permanent-stall class). Without this,
             * a Throwable that is not an IOException - OutOfMemoryError
             * allocating the 1MB chunk buffer (the window legitimately holds
             * up to ~17MB of live 1MB arrays on low-RAM devices), a jcifs
             * RuntimeException, any Error - kills the prefetch thread with
             * NOTHING surfaced to the consumer: every read() then blocks in
             * mLock.wait() forever (no error, no EOF, no recovery - playback
             * stalls permanently). Convert it into the same pending-error
             * channel the consumer already drains, then wake every waiter. */
            synchronized (mLock) {
                mPendingError = new IOException("prefetch thread terminated: " + t, t);
                mLock.notifyAll();
            }
        }
    }

    @Override
    public int read() throws IOException {
        byte[] b = new byte[1];
        int n = read(b, 0, 1);
        return (n == -1) ? -1 : (b[0] & 0xFF);
    }

    @Override
    public int read(byte[] b) throws IOException {
        return read(b, 0, b.length);
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        Chunk current;
        synchronized (mLock) {
            while (true) {
                if (mClosed) {
                    throw new IOException("stream closed");
                }
                if (mCurrent != null && mCurrent.remaining() > 0) {
                    current = mCurrent;
                    break;
                }
                mCurrent = null;
                Chunk c = mQueue.pollFirst();
                if (c != null) {
                    mCurrent = c;
                    current = c;
                    // A window slot opened up; wake the prefetcher.
                    mLock.notifyAll();
                    break;
                }
                if (mPendingError != null) {
                    IOException e = mPendingError;
                    mPendingError = null;
                    throw e;
                }
                if (mEof) {
                    return -1;
                }
                // Wait for the prefetcher to deliver data.
                mLock.notifyAll();
                try {
                    mLock.wait();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted while reading", ie);
                }
            }
        }
        // Only the consumer thread (this one) mutates Chunk.consumed, so reading
        // current.consumed here is race-free; it doubles as the read position.
        int pos = current.consumed;
        int n = Math.min(len, current.remaining());
        System.arraycopy(current.data, pos, b, off, n);
        current.consumed += n;
        return n;
    }

    @Override
    public long skip(long n) throws IOException {
        if (n <= 0) {
            return 0;
        }
        long buffered;
        synchronized (mLock) {
            if (mClosed) {
                throw new IOException("stream closed");
            }
            buffered = (mCurrent != null) ? mCurrent.remaining() : 0;
            for (Chunk c : mQueue) {
                buffered += c.remaining();
            }
            if (n <= buffered) {
                // Seek within the prefetched window: serve from the buffer.
                drain(n);
                return n;
            }
        }
        // Beyond the window: tear down and let the caller reopen at the offset.
        close();
        throw new IOException("seek outside prefetched window");
    }

    /** Drains up to n buffered bytes. Caller must hold mLock. */
    private void drain(long n) {
        while (n > 0) {
            if (mCurrent != null) {
                int take = (int) Math.min(n, mCurrent.remaining());
                mCurrent.consumed += take;
                n -= take;
                if (mCurrent.remaining() == 0) {
                    mCurrent = null;
                }
                continue;
            }
            Chunk c = mQueue.pollFirst();
            if (c == null) {
                return;
            }
            mCurrent = c;
            mLock.notifyAll(); // free a window slot for the prefetcher
        }
    }

    @Override
    public int available() throws IOException {
        synchronized (mLock) {
            int avail = (mCurrent != null) ? mCurrent.remaining() : 0;
            for (Chunk c : mQueue) {
                avail += c.remaining();
            }
            return (avail > Integer.MAX_VALUE) ? Integer.MAX_VALUE : avail;
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (mLock) {
            if (mClosed) {
                return;
            }
            mClosed = true;
            mQueue.clear();
            mLock.notifyAll();
        }
        Thread t = mThread;
        mThread = null;
        if (t != null) {
            t.interrupt();
        }
        mIn.close();
    }
}
