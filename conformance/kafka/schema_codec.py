"""Independent Apache Avro/JSON Schema codec and registry client for live Kafka tests."""

import hashlib
import io
import json
import os
from pathlib import Path
import struct
import sys
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from jsonschema import Draft7Validator


wheel = Path(os.environ['RADDLE_KAFKA_AVRO_WHEEL']).resolve(strict=True)
if hashlib.sha256(wheel.read_bytes()).hexdigest() != '970475dd6457924533966fe761be607c759d5a48390cc8fbed472f7c9a8868f2':
    raise RuntimeError('Expected the Apache Avro 1.12.1 fixture wheel')
sys.path.insert(0, str(wheel))
from avro.io import BinaryDecoder, BinaryEncoder, DatumReader, DatumWriter  # noqa: E402
from avro.schema import parse  # noqa: E402


endpoint = urlsplit(os.environ['RADDLE_KAFKA_TEST_REGISTRY'])
if endpoint.scheme != 'http' or endpoint.hostname != '127.0.0.1' or endpoint.netloc != f'127.0.0.1:{endpoint.port}':
    raise RuntimeError('Only a task-owned loopback Schema Registry is allowed')
if endpoint.path or endpoint.query or endpoint.fragment:
    raise RuntimeError('Expected a Schema Registry authority without a path or query')


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


opener = build_opener(ProxyHandler({}), NoRedirects())


def request(method, route, payload=None, status=200):
    body = None if payload is None else json.dumps(payload).encode()
    headers = {'Content-Type': 'application/vnd.schemaregistry.v1+json'}
    req = Request(endpoint.geturl() + route, data=body, method=method, headers=headers)
    try:
        response = opener.open(req, timeout=12)
    except HTTPError as error:
        response = error
    with response:
        try:
            result = json.loads(response.read(65_536))
        except (ValueError, UnicodeError):
            raise AssertionError(f'{method} {route}: HTTP {response.status}, invalid JSON') from None
        if response.status != status or status == 409:
            fields = result if isinstance(result, dict) else {}
            code, message = fields.get('error_code'), fields.get('message')
            # Schema Registry 8.1.7 Errors.INCOMPATIBLE_SCHEMA_ERROR_CODE is distinct from HTTP 409.
            if (response.status != status or type(code) is not int or code != 40901
                    or not isinstance(message, str) or not message.strip()):
                raise AssertionError(
                    f'{method} {route}: expected HTTP {status}, got HTTP {response.status}, '
                    f'body={type(result).__name__}, error_code={code if type(code) is int else type(code).__name__}, '
                    f'message={type(message).__name__}')
        return result


def avro_schema(version):
    fields = [{'name': 'order', 'type': 'long'}]
    if version >= 2:
        fields.append({'name': 'region', 'type': 'string', 'default': 'unknown'})
    if version == 3:
        fields.append({'name': 'country', 'type': 'string'})
    return {'type': 'record', 'name': 'Order', 'namespace': 'raddle.fixture', 'fields': fields}


def json_schema(version):
    return {
        '$schema': 'http://json-schema.org/draft-07/schema#', 'type': 'object',
        'properties': {'order': {'type': 'integer', 'maximum': [10, 100, 1][version - 1]}},
        'required': ['order'], 'additionalProperties': False,
    }


def encode(kind, schema, value):
    if kind == 'JSON':
        Draft7Validator(json.loads(schema)).validate(value)
        return json.dumps(value, separators=(',', ':')).encode()
    output = io.BytesIO()
    DatumWriter(parse(schema)).write(value, BinaryEncoder(output))
    return output.getvalue()


def decode(kind, writer, reader, data):
    if kind == 'JSON':
        value = json.loads(data)
        Draft7Validator(json.loads(writer)).validate(value)
        Draft7Validator(json.loads(reader)).validate(value)
        return value
    input_bytes = io.BytesIO(data)
    value = DatumReader(parse(writer), parse(reader)).read(BinaryDecoder(input_bytes))
    assert not input_bytes.read(1)
    return value


def schema_by_id(identifier):
    return request('GET', f'/schemas/ids/{identifier}')['schema']


def prepare(kind, subject):
    path = '/subjects/' + subject + '/versions'
    schema = avro_schema if kind == 'AVRO' else json_schema
    versions = [{'schemaType': kind, 'schema': json.dumps(schema(i))} for i in range(1, 4)]
    assert request('PUT', '/config/' + subject, {'compatibility': 'BACKWARD'})['compatibility'] == 'BACKWARD'
    old_id = request('POST', path, versions[0])['id']
    assert request('POST', f'/compatibility{path}/latest', versions[1])['is_compatible'] is True
    new_id = request('POST', path, versions[1])['id']
    assert new_id != old_id
    assert request('POST', f'/compatibility{path}/latest', versions[2])['is_compatible'] is False
    request('POST', path, versions[2], status=409)
    assert request('GET', path) == [1, 2]
    assert request('GET', path + '/latest')['id'] == new_id
    frame = struct.pack('>BI', 0, old_id) + encode(kind, schema_by_id(old_id), {'order': 7})
    return {'old': old_id, 'new': new_id, 'bytes': list(frame)}


def evolve(kind, subject, value):
    old_id = value['id']
    latest = request('GET', f'/subjects/{subject}/versions/latest')
    assert latest['id'] != old_id
    old = decode(kind, schema_by_id(old_id), latest['schema'], bytes(value['body']))
    assert old == ({'order': 7, 'region': 'unknown'} if kind == 'AVRO' else {'order': 7})
    changed = {'order': 70, 'region': old['region']} if kind == 'AVRO' else {'order': 70}
    return {'new': latest['id'], 'bytes': list(encode(kind, latest['schema'], changed))}


def foreign_read(kind, subject, value):
    frame = bytes(value['bytes'])
    magic, identifier = struct.unpack('>BI', frame[:5])
    latest = request('GET', f'/subjects/{subject}/versions/latest')
    assert magic == 0 and latest['id'] == identifier
    schema = schema_by_id(identifier)
    return decode(kind, schema, schema, frame[5:])


def subject_bindings(subject, register):
    # Two independently named schemas accept both bodies. Only subject selection differs.
    bindings = []
    for name, order in ((subject + '-alternate', 7), (subject, 8)):
        schema = dict(json_schema(1 if name == subject else 2), title=name)
        path = '/subjects/' + name + '/versions'
        if register:
            registered = request('POST', path, {'schemaType': 'JSON', 'schema': json.dumps(schema)})
        assert request('GET', path) == [1]
        entry = request('GET', path + '/1')
        identifier = entry['id']
        assert type(identifier) is int and 0 < identifier <= 0xffffffff
        if register:
            assert registered['id'] == identifier
        assert (entry['subject'], entry['version'], entry['schemaType']) == (name, 1, 'JSON')
        writer = schema_by_id(identifier)
        assert json.loads(writer) == json.loads(entry['schema']) == schema
        # Reverse lookup independently rules out membership in the other subject.
        versions = request('GET', f'/schemas/ids/{identifier}/versions')
        assert [(row['subject'], row['version']) for row in versions] == [(name, 1)]
        body = encode('JSON', writer, {'order': order})
        frame = struct.pack('>BI', 0, identifier) + body
        bindings.append({'subject': name, 'id': identifier, 'bytes': list(frame)})
    assert bindings[0]['id'] != bindings[1]['id']
    return bindings


operation, kind, topic = sys.argv[1:]
assert kind in ('AVRO', 'JSON') and topic.startswith('raddle-registry-')
subject = quote(topic + '-value', safe='')
if operation == 'prepare':
    result = prepare(kind, subject)
elif operation in ('register-bindings', 'lookup-bindings'):
    assert kind == 'JSON' and topic.startswith('raddle-registry-binding-')
    result = subject_bindings(subject, operation == 'register-bindings')
elif operation in ('evolve', 'read'):
    value = json.loads(sys.stdin.buffer.read(16_384))
    result = (evolve if operation == 'evolve' else foreign_read)(kind, subject, value)
else:
    raise RuntimeError('Unrecognized codec fixture operation')
print(json.dumps(result, separators=(',', ':')))
