"""Flat production order identifiers shared by S3 keys and local filenames."""

import unicodedata


def safe_production_order_component(value):
    """Keep letters, numbers, combining marks and ``._-``; replace the rest.

    S3 accepts separators and many punctuation characters, but downstream
    filesystem and URL consumers cannot safely use them in an identifier.
    This conversion applies only to derived names, never to document fields.
    """
    result = ''.join(
        character if (
            character.isalnum()
            or unicodedata.category(character).startswith('M')
            or character in '._-'
        ) else '_'
        for character in str(value)
    ).rstrip('.')
    return result or 'unknown'


def make_production_order_id(source, source_stem):
    """ID used for the production order file and the matching box labels."""
    if source.get('directMode') is True:
        return 'T-direct-' + source_stem
    passport = source.get('PasportData') or {}
    fields = (source.get('Article', 'unknown'), passport.get('Batch_number', 'unknown'), source_stem)
    return 'T-' + '-'.join(safe_production_order_component(field) for field in fields)
