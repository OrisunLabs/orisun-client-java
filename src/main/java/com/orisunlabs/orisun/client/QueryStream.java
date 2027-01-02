package com.orisunlabs.orisun.client;

import com.orisun.eventstore.Eventstore;
import io.grpc.Context;
import io.grpc.StatusRuntimeException;

import java.util.Iterator;
import java.util.function.Supplier;

/**
 * The responses to one query, in order. Close it to end the query on the server.
 *
 * <p>Read it from one thread. Any thread may close it, which ends the iteration.
 */
public final class QueryStream implements Iterator<Eventstore.QueryResponse>, Iterable<Eventstore.QueryResponse>,
        AutoCloseable {
    private final Context.CancellableContext context;
    private final Iterator<Eventstore.QueryResponse> responses;
    private final String boundary;
    private volatile boolean closed;

    QueryStream(String boundary, Supplier<Iterator<Eventstore.QueryResponse>> call) {
        this.boundary = boundary;
        this.context = Context.current().withCancellation();
        Context previous = context.attach();
        try {
            this.responses = call.get();
        } finally {
            context.detach(previous);
        }
    }

    /**
     * Waits for the next response. With follow, this can wait without limit.
     *
     * @return false after the last response, or once the stream is closed
     * @throws OrisunException if the query fails
     */
    @Override
    public boolean hasNext() {
        if (closed) {
            return false;
        }
        try {
            boolean next = responses.hasNext();
            if (!next) {
                close();
            }
            return next;
        } catch (StatusRuntimeException e) {
            if (closed) {
                return false;
            }
            close();
            throw OrisunClient.requestException(e, "query", boundary);
        }
    }

    /** Returns the next response. Call {@link #hasNext()} first. */
    @Override
    public Eventstore.QueryResponse next() {
        return responses.next();
    }

    /** Returns this stream, which can be read once. */
    @Override
    public Iterator<Eventstore.QueryResponse> iterator() {
        return this;
    }

    @Override
    public void close() {
        closed = true;
        context.cancel(null);
    }
}
