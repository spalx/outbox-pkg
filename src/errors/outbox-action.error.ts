// Thrown when a message is recorded for an action the transport is not allowed to broadcast.
export class OutboxActionError extends Error {
  constructor(readonly action: string) {
    super(`Action ${action} is not broadcastable`);
    this.name = 'OutboxActionError';
  }
}
