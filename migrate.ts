import { Pool, PoolClient } from 'pg';

interface Migration {
  version: number;
  name: string;
  up: (client: PoolClient) => Pro  mise<void>;
  down: (client: PoolClient) => Promise<void>;
}

class MigrationRunner {
  private pool: Pool;
  private migrations: Migration[] = [];

  constructor(databaseUrl: string) {
    this.pool = new Pool({ connectionString: databaseUrl });
  }

  registerMigration(version: number, name: string, up: any, down: any): void {
    this.migrations.push({ version, name, up, down });
  }

  async initializeMigrationsTable(): Promise<void> {
    const query = `
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version INTEGER PRIMARY KEY,
        name VARCHAR(255) NOT NULL,
        applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        checksum VARCHAR(64)
      );
    `;
    await this.pool.query(query);
  }

  async getAppliedVersions(): Promise<number[]> {
    const result = await this.pool.query('SELECT version FROM schema_migrations ORDER BY version');
    return result.rows.map(row => row.version);
  }

  async applyMigrations(): Promise<void> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      
      const appliedVersions = await this.getAppliedVersions();
      const pendingMigrations = this.migrations
        .sort((a, b) => a.version - b.version)
        .filter(m => !appliedVersions.includes(m.version));
      
      for (const migration of pendingMigrations) {
        console.log(`Applying migration ${migration.version}: ${migration.name}`);
        await migration.up(client);
        await client.query(
          'INSERT INTO schema_migrations (version, name) VALUES ($1, $2)',
          [migration.version, migration.name]
        );
        console.log(`Migration ${migration.version} applied successfully`);
      }
      
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      console.error('Migration failed:', error);
      throw error;
    } finally {
      client.release();
    }
  }

  async rollback(version: number): Promise<void> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      
      const appliedVersions = await this.getAppliedVersions();
      const migrationsToRollback = this.migrations
        .sort((a, b) => b.version - a.version)
        .filter(m => m.version > version && appliedVersions.includes(m.version));
      
      for (const migration of migrationsToRollback) {
        console.log(`Rolling back migration ${migration.version}: ${migration.name}`);
        await migration.down(client);
        await client.query('DELETE FROM schema_migrations WHERE version = $1', [migration.version]);
      }
      
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}

// Example migrations
const runner = new MigrationRunner(process.env.DATABASE_URL || 'postgres://localhost:5432/mydb');

runner.registerMigration(1, 'create_users_table', async (client) => {
  await client.query(`
    CREATE TABLE users (
      id SERIAL PRIMARY KEY,
      email VARCHAR(255) UNIQUE NOT NULL,
      name VARCHAR(255),
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
  `);
}, async (client) => {
  await client.query('DROP TABLE users;');
});

runner.registerMigration(2, 'add_user_roles', async (client) => {
  await client.query(`
    ALTER TABLE users ADD COLUMN role VARCHAR(50) DEFAULT 'user';
    CREATE INDEX idx_users_role ON users(role);
  `);
}, async (client) => {
  await client.query('DROP INDEX idx_users_role;');
  await client.query('ALTER TABLE users DROP COLUMN role;');
});

runner.registerMigration(3, 'create_orders_table', async (client) => {
  await client.query(`
    CREATE TABLE orders (
      id SERIAL PRIMARY KEY,
      user_id INTEGER REFERENCES users(id),
      amount DECIMAL(10,2) NOT NULL,
      status VARCHAR(50) DEFAULT 'pending',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
  `);
}, async (client) => {
  await client.query('DROP TABLE orders;');
});

if (require.main === module) {
  const command = process.argv[2];
  const version = parseInt(process.argv[3]);
  
  runner.initializeMigrationsTable()
    .then(() => {
      if (command === 'up') {
        return runner.applyMigrations();
      } else if (command === 'down' && version) {
        return runner.rollback(version);
      } else {
        console.log('Usage: npm run migrate up | down <version>');
      }
    })
    .catch(console.error)
    .finally(() => runner.close());
}

export { MigrationRunner, runner };
