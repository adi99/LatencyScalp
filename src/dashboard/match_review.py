"""Esports match review: read and edit the team alias file the engine's matcher uses.

The engine re-reads ESPORTS_TEAM_ALIASES_FILE within seconds of a change and
re-matches every esports game, so an alias saved here fixes a rejected game
without a restart, and a removed one withdraws the mapping it made.

An alias joining two different teams would trade the wrong one, so every
change keeps the file's own rules: names compared after the matcher's
normalization, one group per name, and a group never silently merged with
another. Writes are atomic.
"""
import json
import os
import uuid
from pathlib import Path

from src.matching.esports_matcher import ALL_TITLE_TAGS, MAX_ALIAS_FILE_BYTES, TeamAliases, team_key

DEFAULT_PATH = 'data/esports-team-aliases.json'
MAX_NAMES = 10
MAX_NAME_LENGTH = 100


def alias_path(root):
    """The alias file the engine reads: the configured path, relative to the project root."""
    path = Path(os.getenv('ESPORTS_TEAM_ALIASES_FILE') or DEFAULT_PATH)
    return path if path.is_absolute() else Path(root) / path


def read_groups(path):
    """The alias groups in the file; [] when it does not exist. ValueError when it is invalid."""
    path = Path(path)
    if not path.exists():
        return []
    if path.stat().st_size > MAX_ALIAS_FILE_BYTES:
        raise ValueError('The alias file is too large to edit here')
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        TeamAliases._parse(data)
    except (OSError, ValueError, TypeError, AttributeError) as error:
        raise ValueError(f'The alias file is invalid and the engine is ignoring it: {error}. Fix or remove it first.') from None
    return [list(group) for group in data['teams']]


def _write(path, groups):
    data = {'version': 1, 'teams': groups}
    TeamAliases._parse(data)  # never write a file the engine would ignore
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
    try:
        with temporary.open('x', encoding='utf-8') as handle:
            json.dump(data, handle, indent=2, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _names(names):
    if (not isinstance(names, list) or not 2 <= len(names) <= MAX_NAMES
            or any(not isinstance(n, str) or not n.strip() or len(n) > MAX_NAME_LENGTH or '\n' in n for n in names)):
        raise ValueError(f'Give 2 to {MAX_NAMES} team names of up to {MAX_NAME_LENGTH} characters')
    names = [n.strip() for n in names]
    keys = [team_key(n, ALL_TITLE_TAGS) for n in names]
    if not all(keys):
        raise ValueError('Every name needs letters or digits')
    if len(set(keys)) < 2:
        raise ValueError('These names already match without an alias')
    return names, keys


def add_alias(path, names):
    """Record that ``names`` are one team. Extends the one group they share; never joins two groups."""
    names, keys = _names(names)
    groups = read_groups(path)
    touching = [i for i, group in enumerate(groups) if {team_key(n, ALL_TITLE_TAGS) for n in group} & set(keys)]
    if len(touching) > 1:
        raise ValueError('These names are already in different alias groups; joining them would make two teams one. '
                         'Remove the wrong group first.')
    if touching:
        group = groups[touching[0]]
        known = {team_key(n, ALL_TITLE_TAGS) for n in group}
        for name, key in zip(names, keys):
            if key not in known:
                known.add(key)
                group.append(name)
    else:
        unique, seen = [], set()
        for name, key in zip(names, keys):
            if key not in seen:
                seen.add(key)
                unique.append(name)
        groups.append(unique)
    _write(path, groups)
    return groups


def remove_alias(path, group):
    """Remove the alias group equal to ``group`` (as listed by read_groups)."""
    if not isinstance(group, list) or not all(isinstance(n, str) for n in group):
        raise ValueError('Name the alias group to remove')
    groups = read_groups(path)
    if group not in groups:
        raise ValueError('That alias group is no longer in the file. Reload first.')
    groups.remove(group)
    _write(path, groups)
    return groups
