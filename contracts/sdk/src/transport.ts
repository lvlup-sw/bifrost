import { releaseWhenSettled } from "./lifecycle.js";
import {
  connect,
  constants,
  type ClientHttp2Session,
  type OutgoingHttpHeaders,
  type SecureClientSessionOptions,
} from "node:http2";
import { bindAbort, BoundedUtf8StreamReader, type TransportReply } from "./wire.js";

/**
 * Binds a session lifecycle listener that detaches when `signal` aborts (BFT003). The function that
 * it gives detaches the listener at once and also releases the abort subscription, so a signal that
 * outlives the listener holds nothing of it (BFT006).
 */
export function bindSessionListener(
  session: {
    on: (event: string, listener: () => void) => unknown;
    off: (event: string, listener: () => void) => unknown;
  },
  event: string,
  listener: () => void,
  signal?: AbortSignal,
): () => void {
  if (signal?.aborted) {
    return () => undefined;
  }
  session.on(event, listener);
  let attached = true;
  const off = (): void => {
    if (!attached) return;
    attached = false;
    session.off(event, listener);
  };
  const binding = bindAbort(signal, off);
  return (): void => {
    binding.dispose();
    off();
  };
}

/**
 * One HTTP/2 connection to a peer, opened on first use and opened again after it
 * closes. A `http:` address uses HTTP/2 with prior knowledge, as `Bifrost.Server`
 * does, and a `https:` address uses TLS.
 */
export class Http2Peer {
  /** The address of the peer. */
  readonly origin: URL;

  /** The TLS settings of a `https:` address. */
  private readonly tls: SecureClientSessionOptions | undefined;

  /** The open connection, when there is one. */
  private session: ClientHttp2Session | undefined;

  /** The requests that have no answer yet. An idle connection does not keep the process alive. */
  private pending = 0;

  /** Creates the peer for one address. */
  constructor(origin: URL, tls?: SecureClientSessionOptions) {
    this.origin = origin;
    this.tls = tls;
  }

  /** Sends one request and reads the whole answer. */
  request(
    method: string,
    pathAndQuery: string,
    body: Uint8Array | undefined,
    headers: Readonly<Record<string, string>>,
    signal?: AbortSignal,
  ): Promise<TransportReply> {
    signal?.throwIfAborted();
    const session = this.open();
    const outgoing: OutgoingHttpHeaders = {
      ...headers,
      [constants.HTTP2_HEADER_METHOD]: method,
      [constants.HTTP2_HEADER_PATH]: pathAndQuery,
    };
    if (body !== undefined) {
      outgoing[constants.HTTP2_HEADER_CONTENT_TYPE] = "application/json";
    }
    const stream = session.request(outgoing, { endStream: body === undefined, signal });
    this.pending += 1;
    session.ref();
    const settled = BoundedUtf8StreamReader.readClientReply(
      stream,
      constants,
      this.origin.origin,
      body,
    );
    return releaseWhenSettled(settled, () => this.release(session));
  }

  /** Counts one answered request. The last one lets an idle connection stop keeping the process alive. */
  private release(session: ClientHttp2Session): void {
    this.pending -= 1;
    if (this.pending !== 0) {
      return;
    }
    if (!session.destroyed) {
      session.unref();
    }
    const current = this.session;
    if (current !== undefined && current !== session && !current.destroyed) {
      current.unref();
    }
  }

  /** Closes the connection. A later request opens a new one. */
  close(): void {
    const current = this.session;
    this.session = undefined;
    if (current !== undefined && !current.closed && !current.destroyed) {
      current.close();
    }
  }

  /** Gives the open connection, or opens one. */
  private open(): ClientHttp2Session {
    const current = this.session;
    if (current !== undefined && !current.closed && !current.destroyed) {
      return current;
    }
    const session = this.tls === undefined ? connect(this.origin) : connect(this.origin, this.tls);
    const controller = new AbortController();
    const detachSession = (): void => {
      if (this.session === session) {
        this.session = undefined;
      }
    };
    const onClose = (): void => {
      detachSession();
      controller.abort();
    };
    bindSessionListener(session, "error", detachSession, controller.signal);
    bindSessionListener(session, "goaway", detachSession, controller.signal);
    bindSessionListener(session, "close", onClose, controller.signal);
    session.unref();
    this.session = session;
    return session;
  }
}
