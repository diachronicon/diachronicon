"""annotation_draft: base_snapshot + published_at

Revision ID: 002_annotation_draft_publish
Revises: 001_diachronicon_schema
Create Date: 2026-12-01

base_snapshot  — the construction as it was when an "edit existing" draft was
                 opened (form_data JSON); lets a reviewer see what changed.
published_at   — when the draft was written to the public tables; used to
                 refuse publishing a stale edit over a newer one.
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = '002_annotation_draft_publish'
down_revision = '001_diachronicon_schema'
branch_labels = None
depends_on = None


def _columns(table: str) -> set:
    conn = op.get_bind()
    return {row[1] for row in conn.execute(sa.text(f"PRAGMA table_info('{table}')"))}


def upgrade() -> None:
    cols = _columns('annotation_draft')
    with op.batch_alter_table('annotation_draft') as batch:
        if 'base_snapshot' not in cols:
            batch.add_column(sa.Column('base_snapshot', sa.Text(), nullable=True))
        if 'published_at' not in cols:
            batch.add_column(sa.Column('published_at', sa.DateTime(), nullable=True))


def downgrade() -> None:
    cols = _columns('annotation_draft')
    with op.batch_alter_table('annotation_draft') as batch:
        if 'published_at' in cols:
            batch.drop_column('published_at')
        if 'base_snapshot' in cols:
            batch.drop_column('base_snapshot')
