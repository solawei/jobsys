import os
import tempfile
import unittest

from jobsys.db import get_connection, init_db


class JobsysTestCase(unittest.TestCase):
    """
    Shared base class for any test that needs a fresh, isolated SQLite
    database file. Subclasses get self.db_path automatically, and
    optionally self.conn if they call self._open_conn() in their own setUp.

    Handles creation and cleanup of the .db file and -wal/-shm files.
    """

    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        os.remove(self.db_path)  # init_db creates it fresh
        init_db(self.db_path)

    def tearDown(self):
        for suffix in ("", "-wal", "-shm"):
            path = self.db_path + suffix
            if os.path.exists(path):
                os.remove(path)

    def _open_conn(self):
        """Convenience for subclasses that want a ready-to-use connection."""
        return get_connection(self.db_path)