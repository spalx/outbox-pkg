export class OutboxActionError extends Error {
  constructor(readonly action: string) {
    super(`Action ${action} is not broadcastable`);
    this.name = 'OutboxActionError';
  }
}
