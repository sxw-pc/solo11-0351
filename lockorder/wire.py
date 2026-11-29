import hashlib
import json
import re


class Rejected(ValueError):
    def __init__(self, code, **details):
        super().__init__(code)
        self.result = {'status': code, **details}


def encode(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False)


def fingerprint(value):
    return hashlib.sha256(encode(value).encode('ascii')).hexdigest()


def name(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,79}', value):
        raise Rejected('bad_identifier', value=value)
    return value


def number(value, minimum=0):
    if type(value) is not int or not minimum <= value < 2**62:
        raise Rejected('bad_number', value=value)
    return value


def digest(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
        raise Rejected('bad_digest', value=value)
    return value


def names(values):
    if not isinstance(values, list):
        raise Rejected('expected_name_list')
    result = [name(value) for value in values]
    if len(result) != len(set(result)):
        raise Rejected('duplicate_member')
    return result
