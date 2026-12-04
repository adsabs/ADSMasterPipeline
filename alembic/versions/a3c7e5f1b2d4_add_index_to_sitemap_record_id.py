"""add index to sitemap.record_id

Revision ID: a3c7e5f1b2d4
Revises: 1d216b5e6c90
Create Date: 2026-12-04 00:00:00.000000

"""

revision = 'a3c7e5f1b2d4'
down_revision = '1d216b5e6c90'

from alembic import op


def upgrade():
    op.execute('CREATE INDEX IF NOT EXISTS ix_sitemap_record_id ON sitemap (record_id)')


def downgrade():
    op.execute('DROP INDEX IF EXISTS ix_sitemap_record_id')
