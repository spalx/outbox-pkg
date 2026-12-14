export interface OwedRow {
  id: string;
  correlation_id: string;
  action: string;
  message: string;
  attempts: number;
}
