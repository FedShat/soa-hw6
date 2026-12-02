from cassandra.query import SimpleStatement

from .cassandra import open_cluster
from .config import DATACENTER, KEYSPACE, ROOT


def main():
    with open_cluster() as cluster:
        session = cluster.connect()
        session.execute(f"""
            CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
            WITH replication = {{'class': 'NetworkTopologyStrategy', '{DATACENTER}': 3}}
        """)
        session.set_keyspace(KEYSPACE)
        session.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                migration text PRIMARY KEY,
                applied_at timestamp
            )
        """)
        select = session.prepare("SELECT migration FROM schema_migrations WHERE migration = ?")
        insert = session.prepare(
            "INSERT INTO schema_migrations (migration, applied_at) VALUES (?, toTimestamp(now()))"
        )

        for path in sorted((ROOT / "migrations").glob("*.cql")):
            if session.execute(select, (path.stem,)).one() is not None:
                continue
            for cql in filter(None, map(str.strip, path.read_text().split(";"))):
                session.execute(SimpleStatement(cql), timeout=30)
            session.execute(insert, (path.stem,))
            print(f"Applied migration {path.stem}")


if __name__ == "__main__":
    main()
