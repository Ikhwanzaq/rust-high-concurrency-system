import unittest

from check_cluster_placement import encode


class CheckClusterPlacementEncodingTests(unittest.TestCase):
    def test_bytes_are_encoded_without_python_repr(self):
        self.assertEqual(
            encode((b"GET", b"cluster-counter-3{counter-3}")),
            b"*2\r\n$3\r\nGET\r\n$28\r\ncluster-counter-3{counter-3}\r\n",
        )

    def test_text_and_integer_arguments_are_encoded(self):
        self.assertEqual(
            encode(("CLUSTER", "GETKEYSINSLOT", 4755, 10000)),
            b"*4\r\n$7\r\nCLUSTER\r\n$13\r\nGETKEYSINSLOT\r\n"
            b"$4\r\n4755\r\n$5\r\n10000\r\n",
        )


if __name__ == "__main__":
    unittest.main()
