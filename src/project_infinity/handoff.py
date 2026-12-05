"""Bounded, explicit context packets. Caller must sanitize all content."""
import json

def packet(role, task, acceptance, references, decisions=()):
    if not all(isinstance(v, (list, tuple)) for v in (acceptance, references, decisions)):
        raise ValueError("Expected explicit lists or tuples")
    values = (role, task, *acceptance, *references, *decisions)
    if not all(isinstance(v, str) and 0 < len(v) <= 1000 for v in values):
        raise ValueError("Expected bounded nonempty strings")
    result = dict(role=role, task=task, acceptance=list(acceptance),
                  references=list(references), decisions=list(decisions))
    if len(json.dumps(result).encode()) > 16384:
        raise ValueError("Packet exceeds 16 KiB")
    return result
