"""Account-opening identity matching. All writes commit with the account links.

The endpoint reads the saved application; clients never choose a contact ID or
claim that applicant-supplied identity was verified. No provider calls occur in
this transaction.
"""
import hashlib
import json
import re
import unicodedata
import uuid
from datetime import datetime

from sqlalchemy import func, or_, select, text
from sqlalchemy.exc import SQLAlchemyError

from src.utils.exception import ServiceError


def name_key(value):
    value = unicodedata.normalize('NFKD', str(value or '')).casefold()
    return ' '.join(''.join(c if c.isalnum() else ' ' for c in value if not unicodedata.combining(c)).split())


def email_key(value):
    return (value or '').strip().lower()


def fail(outcome, message):
    raise ServiceError(message, 409, 'contact_identity_' + outcome, {'outcome': outcome})


def person_data(holder):
    if not isinstance(holder, dict) or not isinstance(holder.get('name'), dict):
        raise ServiceError('Holder identity is malformed.', 422, 'contact_identity_invalid')
    name = holder.get('name') or {}
    result = {'name': ' '.join(str(name.get(k) or '').strip() for k in ('first', 'last')).strip(),
              'email': str(holder.get('email') or '').strip() or None, 'type': 'person',
              'external_id': str(holder.get('externalId') or '').strip() or None,
              'entity_id': holder.get('entityId'), 'holder': holder}
    if not result['name']:
        raise ServiceError('Holder name is required.', 422, 'contact_identity_invalid')
    if result['entity_id'] is not None:
        try:
            if isinstance(result['entity_id'], bool):
                raise ValueError()
            result['entity_id'] = int(str(result['entity_id']))
            if not 0 < result['entity_id'] < 2**63:
                raise ValueError()
        except (ValueError, TypeError):
            raise ServiceError('Invalid holder entity identifier.', 422, 'contact_identity_invalid') from None
    return result


def _applicants(application):
    if not isinstance(application, dict) or not isinstance(application.get('customer'), dict):
        raise ServiceError('A saved application customer is required.', 422, 'contact_identity_invalid')
    customer = application['customer']
    kind = customer.get('type')
    if kind == 'INDIVIDUAL':
        holders = (customer.get('accountHolder') or {}).get('accountHolderDetails') or []
        if len(holders) != 1:
            raise ServiceError('One individual holder is required.', 422, 'contact_identity_invalid')
        return [person_data(holders[0])]
    if kind == 'JOINT':
        joint = customer.get('jointHolders') or {}
        first, second = joint.get('firstHolderDetails') or [], joint.get('secondHolderDetails') or []
        if len(first) != 1 or len(second) != 1:
            raise ServiceError('Both joint holders are required.', 422, 'contact_identity_invalid')
        return [person_data(first[0]), person_data(second[0])]
    if kind == 'ORG':
        org = customer.get('organization') or {}
        company = str(((org.get('identifications') or [{}])[0]).get('name') or '').strip()
        holders = (org.get('associatedEntities') or {}).get('associatedIndividuals') or []
        if not company or not holders:
            raise ServiceError('A company and its associated people are required.', 422, 'contact_identity_invalid')
        return [{'name': company, 'email': str(customer.get('email') or '').strip() or None,
                 'type': 'company', 'external_id': customer.get('externalId'),
                 'entity_id': None, 'holder': {}}] + [person_data(h) for h in holders]
    raise ServiceError('Unsupported application customer type.', 422, 'contact_identity_invalid')


def applicants(application):
    people = _applicants(application)
    contact_keys = [(p['type'], name_key(p['name']), email_key(p['email'])) for p in people]
    if any(not name for _, name, _ in contact_keys):
        raise ServiceError('Holder name is required.', 422, 'contact_identity_invalid')
    if len(set(contact_keys)) != len(contact_keys):
        fail('ambiguous', 'Different application holders have the same name and email. AGM review is required.')
    for field in ('external_id', 'entity_id'):
        supplied = [p[field] for p in people if p['type'] == 'person' and p[field] is not None]
        if len(supplied) != len(set(supplied)):
            fail('conflict', 'Different holders share a person identifier. AGM review is required.')
    return people


def identity_fingerprint(people):
    """Keep the existing Hub snapshot format while matching by name and email."""
    values = []
    for person in people:
        holder = person['holder']
        identification = holder.get('identification') or {}
        country = str(identification.get('issuingCountry') or '').strip().upper()
        documents = []
        for field in ('passport', 'nationalCard', 'driversLicense'):
            number = identification.get(field)
            if isinstance(number, str) and number:
                documents.append((field, country, re.sub(r'[\s.\-]', '', number).upper()))
        values.append([person['type'], person['name'], person['external_id'],
                       str(person['entity_id']) if person['entity_id'] is not None else None,
                       holder.get('dateOfBirth') or None, sorted(documents)])
    return hashlib.sha256(json.dumps(values, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def reconcile_application_contacts(db, account_id, expected_identity_fingerprint=None):
    try:
        account_id = uuid.UUID(str(account_id))
    except (ValueError, TypeError, AttributeError):
        raise ServiceError('A valid account_id is required.', 422, 'contact_identity_invalid') from None
    try:
        return _reconcile(db, account_id, expected_identity_fingerprint)
    except SQLAlchemyError:
        # SQLAlchemy errors can embed parameter values, including identity data.
        raise ServiceError('Contact setup is temporarily unavailable.', 503, 'contact_identity_unavailable') from None


def _reconcile(db, account_id, expected_identity_fingerprint=None):
    tables = db.metadata.tables
    contacts, accounts, links = (tables[t] for t in ('contact', 'account', 'account_contact'))
    stamp = datetime.now().strftime('%Y%m%d%H%M%S')
    result = []
    with db.engine.begin() as conn:
        # Short critical section: serializes identity creation across applications.
        # It includes no screening, document upload, browser work or broker calls.
        key = int.from_bytes(hashlib.sha256(b'application-contact-identity-v1').digest()[:8], 'big', signed=True)
        conn.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': key})
        account = conn.execute(select(accounts).where(accounts.c.id == account_id).with_for_update()).mappings().one_or_none()
        if not account:
            raise ServiceError('Application account not found.', 404, 'contact_identity_account_missing')
        if account['ibkr_account_number']:
            raise ServiceError('Contact setup is limited to pending applications.', 409, 'contact_identity_not_pending')
        people = applicants(account['application_json'])
        if expected_identity_fingerprint is not None and identity_fingerprint(people) != expected_identity_fingerprint:
            raise ServiceError('The saved applicants changed. Save the current details and retry.', 409, 'application_changed')
        account_links = conn.execute(select(links, contacts.c.type.label('contact_type'),
                                           contacts.c.name.label('contact_name'),
                                           contacts.c.email.label('contact_email'))
            .join(contacts, contacts.c.id == links.c.contact_id)
            .where(links.c.account_id == account_id)).mappings().all()
        chosen = set()
        for person in people:
            contact_id = _match_contact(conn, tables, account_links, person)
            if any(
                link['contact_id'] != contact_id
                and (link['contact_type'] or 'person') == person['type']
                and ((person['external_id'] and link['external_id'] == person['external_id'])
                     or (person['entity_id'] is not None and link['entity_id'] == person['entity_id']))
                for link in account_links
            ):
                fail('conflict', 'An existing holder link has a different name. AGM review is required.')
            created = contact_id is None
            if created:
                contact_id = uuid.uuid4()
                conn.execute(contacts.insert().values(id=contact_id, name=person['name'], email=person['email'],
                                                     type=person['type'], created=stamp, updated=stamp))
            else:
                contact = conn.execute(select(contacts).where(contacts.c.id == contact_id).with_for_update()).mappings().one()
                if contact['type'] and contact['type'] != person['type']:
                    fail('conflict', 'Company and person identity cannot be combined. AGM review is required.')
                if name_key(contact['name']) != name_key(person['name']):
                    fail('conflict', 'Contact name disagrees with the linked identity. AGM review is required.')
                if not contact['type']:
                    conn.execute(contacts.update().where(contacts.c.id == contact_id).values(type=person['type'], updated=stamp))
            if contact_id in chosen:
                fail('conflict', 'Different application holders resolve to the same contact. AGM review is required.')
            chosen.add(contact_id)
            own_links = [l for l in account_links if l['contact_id'] == contact_id]
            compatible = [l for l in own_links if
                (person['type'] == 'company' or person['entity_id'] is None or l['entity_id'] in (None, person['entity_id'])) and
                (not person['external_id'] or l['external_id'] in (None, '', person['external_id']))]
            if own_links and not compatible:
                fail('conflict', 'Existing account link has conflicting holder identifiers. AGM review is required.')
            if compatible:
                for link in compatible:
                    patch = {}
                    if person['type'] == 'company' and link['entity_id'] is not None:
                        patch['entity_id'] = None
                    elif link['entity_id'] is None and person['entity_id'] is not None:
                        patch['entity_id'] = person['entity_id']
                    if not link['external_id'] and person['external_id']:
                        patch['external_id'] = person['external_id']
                    if patch:
                        conn.execute(links.update().where(links.c.id == link['id']).values(**patch, updated=stamp))
            else:
                conn.execute(links.insert().values(id=uuid.uuid4(), account_id=account_id, contact_id=contact_id,
                    entity_id=person['entity_id'], external_id=person['external_id'], created=stamp, updated=stamp))
            result.append({'name': person['name'], 'contact_id': str(contact_id), 'type': person['type'],
                           'entityId': str(person['entity_id']) if person['entity_id'] is not None else None,
                           'externalId': person['external_id'], 'outcome': 'created' if created else 'matched'})
    return {'linked_contacts': result}


def _match_contact(conn, tables, account_links, person):
    # Only reuse an existing account's own links or contacts without client
    # records. A public applicant's name cannot grant access to another
    # account's documents or screening.
    name = name_key(person['name'])
    email = email_key(person['email'])
    kind = person['type']
    named_links = [link for link in account_links
                   if (link['contact_type'] or 'person') == kind and name_key(link['contact_name']) == name]
    # Preserve a saved holder's link when their email is edited or was absent.
    matches = {link['contact_id'] for link in named_links if
               (person['external_id'] and link['external_id'] == person['external_id'])
               or (person['entity_id'] is not None and link['entity_id'] == person['entity_id'])}
    if not matches:
        matches = {link['contact_id'] for link in named_links if email_key(link['contact_email']) == email}
    if not matches and email:
        contacts = tables['contact']
        eligible_type = contacts.c.type == kind
        if kind == 'person':
            eligible_type = or_(eligible_type, contacts.c.type.is_(None))
        # Temporary name and email matching. See agm-api #335.
        excluded = ('risk_profile', 'investment_proposal', 'account_contact', 'contact_identity',
                    'contact_identity_document', 'contact_document', 'contact_screening', 'user', 'advisor')
        available = select(contacts.c.id, contacts.c.name).where(
            eligible_type,
            func.lower(func.trim(contacts.c.email)) == email,
            *(~select(tables[table].c.contact_id)
              .where(tables[table].c.contact_id == contacts.c.id).exists() for table in excluded),
        )
        matches = {row.id for row in conn.execute(available) if name_key(row.name) == name}
    if len(matches) > 1:
        fail('ambiguous', 'More than one contact matches this holder. AGM review is required.')
    return next(iter(matches), None)
