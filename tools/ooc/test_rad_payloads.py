"""Evidence-comparison tests; fixture payloads are not full RAD validation cases."""
import json
from pathlib import Path
import struct
import tempfile
import unittest

from compare_rad_payloads import METADATA_LIMIT, compare, fingerprint


class PayloadTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)

    def tearDown(self):
        self.directory.cleanup()

    def write(self, name, comment="time=1", payload=b"RADCtest", reserve=0, profile=1, mutate=None):
        meta = {"version": 1, "type": "gsplat", "count": 3, "maxSh": 0, "lodTree": True,
                "chunkSize": 65536, "allChunkBytes": len(payload),
                "chunks": [{"offset": 0, "bytes": len(payload)}],
                "splatEncoding": {"rgbMax": profile}, "comment": comment}
        if mutate:
            mutate(meta)
        raw = json.dumps(meta, indent=2 if reserve else None).encode()
        raw += b" " * reserve
        path = self.root / name
        path.write_bytes(b"RAD0" + struct.pack("<I", len(raw)) + raw + b"\0" * ((-len(raw)) % 8) + payload)
        return path

    def test_only_comment_format_and_reserved_whitespace_can_differ(self):
        left = self.write("left.rad")
        right = self.write("right.rad", comment="time=900; producer=another", reserve=101)
        result = compare(left, right)
        self.assertTrue(result["equal"])
        self.assertNotEqual(result["left"]["sha256"], result["right"]["sha256"])
        self.assertEqual(result["excluded_metadata_fields"], ["comment"])

    def test_profile_difference_is_not_hidden_by_matching_payload(self):
        result = compare(self.write("left.rad"), self.write("right.rad", profile=2))
        self.assertFalse(result["equal"])
        self.assertFalse(result["metadata_without_comment_equal"])
        self.assertTrue(result["encoded_payload_equal"])

    def test_payload_difference_is_not_hidden_by_matching_metadata(self):
        result = compare(self.write("left.rad"), self.write("right.rad", payload=b"RADCTest"))
        self.assertFalse(result["equal"])
        self.assertTrue(result["metadata_without_comment_equal"])
        self.assertFalse(result["encoded_payload_equal"])

    def test_invalid_ranges_external_files_and_truncation_are_rejected(self):
        mutations = [lambda m: m["chunks"][0].update(offset=1),
                     lambda m: m["chunks"][0].update(filename="external.radc"),
                     lambda m: m.update(allChunkBytes=9)]
        for index, mutation in enumerate(mutations):
            with self.subTest(case=index), self.assertRaises(ValueError):
                fingerprint(self.write(f"invalid-{index}.rad", mutate=mutation))
        for suffix in (b"", b"extra"):
            path = self.write("invalid-size.rad")
            raw = path.read_bytes()
            path.write_bytes(raw[:-1] if not suffix else raw + suffix)
            with self.subTest(suffix=suffix), self.assertRaises(ValueError):
                fingerprint(path)

    def test_metadata_bound_and_nonzero_alignment_are_rejected(self):
        path = self.root / "oversize.rad"
        path.write_bytes(b"RAD0" + struct.pack("<I", METADATA_LIMIT + 1))
        with self.assertRaisesRegex(ValueError, "consumer limit"):
            fingerprint(path)
        path = self.write("padding.rad")
        raw = bytearray(path.read_bytes())
        length = struct.unpack("<I", raw[4:8])[0]
        if length % 8 == 0:
            path = self.write("padding.rad", reserve=1)
            raw = bytearray(path.read_bytes())
            length = struct.unpack("<I", raw[4:8])[0]
        self.assertNotEqual(length % 8, 0)
        raw[8 + length] = 1
        path.write_bytes(raw)
        with self.assertRaisesRegex(ValueError, "alignment"):
            fingerprint(path)


if __name__ == "__main__":
    unittest.main()
