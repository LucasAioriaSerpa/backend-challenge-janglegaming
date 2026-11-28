import { MikroORM } from '@mikro-orm/postgresql';
import config from '../../../../mikro-orm.config';

type MigrationCommand = 'up' | 'down' | 'pending' | 'list';

async function main(): Promise<void> {
  const command = (process.argv[2] ?? 'up') as MigrationCommand;
  const orm = await MikroORM.init(config);

  try {
    const migrator = orm.migrator;

    switch (command) {
      case 'up': {
        const executed = await migrator.up();
        console.log(
          `[migrator] Applied ${executed.length} migration(s):`,
          executed.map((m) => m.name),
        );
        break;
      }
      case 'down': {
        const reverted = await migrator.down();
        console.log(
          `[migrator] Reverted ${reverted.length} migration(s):`,
          reverted.map((m) => m.name),
        );
        break;
      }
      case 'pending': {
        const pending = await migrator.getPending();
        console.log(
          `[migrator] Pending migrations (${pending.length}):`,
          pending.map((m) => m.name),
        );
        break;
      }
      case 'list': {
        const executed = await migrator.getExecuted();
        console.log(
          `[migrator] Executed migrations (${executed.length}):`,
          executed.map((m) => m.name),
        );
        break;
      }
      default: {
        throw new Error(`Unsupported migration command: ${String(command)}`);
      }
    }
  } finally {
    await orm.close(true);
  }
}

main().catch((err: unknown) => {
  console.error('[migrator] Migration execution failed:', err);
  process.exit(1);
});
