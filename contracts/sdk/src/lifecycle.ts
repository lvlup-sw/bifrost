/**
 * Release a resource when the operation settles, preserving its value or error. This module has
 * no Node dependencies so the Durable Object controller and both transports use the same scope.
 */
export function releaseWhenSettled<T>(work: Promise<T>, release: () => void): Promise<T> {
  return work.finally(release);
}
