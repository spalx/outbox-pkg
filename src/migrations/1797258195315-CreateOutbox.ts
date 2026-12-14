import { MigrationInterface, QueryRunner } from 'typeorm';

export class CreateOutbox1797258195315 implements MigrationInterface {
  name = 'CreateOutbox1797258195315';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS "outbox" (
        "id" uuid NOT NULL,
        "sequence" BIGSERIAL NOT NULL,
        "correlation_id" character varying NOT NULL,
        "action" character varying NOT NULL,
        "message" text NOT NULL,
        "attempts" integer NOT NULL DEFAULT 0,
        "next_attempt_at" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
        "last_error" text,
        "created_at" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
        CONSTRAINT "PK_outbox" PRIMARY KEY ("id"),
        CONSTRAINT "UQ_outbox_sequence" UNIQUE ("sequence")
      )
    `);
    await queryRunner.query(
      `CREATE INDEX IF NOT EXISTS "IDX_outbox_due" ON "outbox" ("next_attempt_at", "sequence")`
    );
    await queryRunner.query(
      `CREATE INDEX IF NOT EXISTS "IDX_outbox_correlation" ON "outbox" ("correlation_id", "sequence")`
    );
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE IF EXISTS "outbox"`);
  }
}
