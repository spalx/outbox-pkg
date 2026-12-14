import { Column, CreateDateColumn, Entity, Index, PrimaryColumn } from 'typeorm';

import { OUTBOX_TABLE } from '../constants/outbox.constants';

// A broadcast message still owed to the transport. The row is deleted once the transport accepts it.
@Entity(OUTBOX_TABLE)
@Index('IDX_outbox_due', ['next_attempt_at', 'sequence'])
@Index('IDX_outbox_correlation', ['correlation_id', 'sequence'])
export class OutboxMessage {
  // The message's own id, kept when it is broadcast.
  @PrimaryColumn({ type: 'uuid' })
  id!: string;

  // The order the messages were recorded in.
  @Column({ type: 'bigint', generated: 'increment', unique: true, insert: false, update: false })
  sequence!: string;

  @Column({ type: 'varchar' })
  correlation_id!: string;

  @Column({ type: 'varchar' })
  action!: string;

  // The whole message as JSON, encrypted when the outbox has a cipher.
  @Column({ type: 'text' })
  message!: string;

  @Column({ type: 'integer', default: 0 })
  attempts!: number;

  @Column({ type: 'timestamptz', default: () => 'now()' })
  next_attempt_at!: Date;

  @Column({ type: 'text', nullable: true })
  last_error!: string | null;

  @CreateDateColumn({ type: 'timestamptz' })
  created_at!: Date;
}
