"""Admission of the requested GTIN only. No decisions about existing orders."""
from .chat_intake import CatalogMiss, InputRejected


def _feed_card(feed, gtin):
    if (not isinstance(feed, dict) or feed.get('errors') or feed.get('error')
            or feed.get('errorCode') or feed.get('code') or feed.get('message')):
        raise ValueError('Ambiguous catalog response')
    rows = feed.get('result')
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise ValueError('Expected one catalog card')
    card = rows[0]
    if any(card.get(k) for k in ('error', 'errors', 'errorCode')):
        raise ValueError('Catalog returned an error for this GTIN')
    ids = card.get('identified_by')
    if (not isinstance(ids, list) or not any(
            isinstance(item, dict) and item.get('type') == 'gtin'
            and isinstance(item.get('value'), str) and item['value'].isdigit()
            and item['value'].zfill(14) == gtin for item in ids)):
        raise ValueError('Catalog did not confirm the requested GTIN')
    return card


def _read(nk, gtin):
    feed = nk.feedProduct(gtin)
    if feed is not None:
        return _feed_card(feed, gtin)
    # A subaccount sees 403 for a normal lookup. A draft may be entirely
    # absent from product/info, so ask NK directly before considering a miss.
    missing = nk.feed_404_gtin == gtin
    if not missing and nk.feed_status != 403:
        raise ValueError('Catalog unavailable')
    linked = nk.feedProduct(gtin, subaccount=True)
    if linked is not None:
        return _feed_card(linked, gtin)
    if not missing or nk.feed_404_gtin != gtin:
        raise ValueError('Catalog access or subaccount lookup failed')

    info = nk.product_info(gtin, strict=True)
    if info is None:
        if nk.empty_info_gtin == gtin:
            raise CatalogMiss('Catalog card not found')
        raise ValueError('Product info unavailable')
    if info.get('gtin') != gtin:
        raise ValueError('Product info GTIN mismatch')
    return dict(producer_inn=info.get('inn'), is_set=info.get('isSet'),
                good_status=info.get('goodStatus'), good_signed=info.get('goodSignedFlag'))


def admitted_card(nk, gtin):
    card = _read(nk, gtin)
    status, signed = card.get('good_status'), card.get('good_signed')
    if (status not in ('published', 'draft', 'moderation', 'errors', 'notsigned')
            or type(signed) is not bool):
        raise ValueError('Catalog did not confirm publication and signature')
    if status != 'published' and not signed:
        raise InputRejected('input_card_unpublished_unsigned')
    if status != 'published':
        raise InputRejected('input_card_unpublished')
    if not signed:
        raise InputRejected('input_card_unsigned')
    if type(card.get('is_set')) is not bool:
        raise ValueError('NK did not confirm UNIT/SET type')
    return card
