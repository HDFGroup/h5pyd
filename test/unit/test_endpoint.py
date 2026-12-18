##############################################################################
# Copyright by The HDF Group.                                                #
# All rights reserved.                                                       #
#                                                                            #
# This file is part of H5Serv (HDF5 REST Server) Service, Libraries and      #
# Utilities.  The full HDF5 REST Server copyright notice, including          #
# terms governing use, modification, and redistribution, is contained in     #
# the file COPYING, which can be found at the root of the source code        #
# distribution tree.  If you do not have access to this file, you may        #
# request a copy from help@hdfgroup.org.                                     #
##############################################################################
""" Endpoints HttpConn can't send requests to, including the removed direct mode's "local",
are rejected with a message that says why, and hsconfigure can replace a saved one """

import contextlib
import io
import os
import unittest
from unittest import mock

from stubs import StubServer, scratch_home

import requests_unixsocket

import h5pyd
from h5pyd.httpconn import HttpConn
from h5pyd._apps import hsconfigure

DIRECT_MODE = "direct mode was removed"


def ready_server():
    return StubServer(lambda method, path, params, body: (200, {"state": "READY"}))


class TestEndpoint(unittest.TestCase):

    def test_accepted(self):
        cases = {
            "http://localhost:5101": "http://localhost:5101",
            " https://hsds.example.org/ ": "https://hsds.example.org",
            "HTTPS://hsds.example.org": "HTTPS://hsds.example.org",
            "HTTP+UNIX://%2Ftmp%2Fx.sock": "HTTP+UNIX://%2Ftmp%2Fx.sock",
        }
        with scratch_home():
            for endpoint, cleaned in cases.items():
                conn = HttpConn(None, endpoint=endpoint)
                self.assertEqual(conn.endpoint, cleaned)
            conn = HttpConn(None, endpoint="HTTP+UNIX://%2Ftmp%2Fx.sock")
            conn.open()
            self.assertIsInstance(conn._s, requests_unixsocket.Session)
            conn.close()

    def test_rejected(self):
        cases = {
            "local": DIRECT_MODE,
            "LOCAL[4]/": DIRECT_MODE,
            "localhost:5101": "must start with",
            "ftp://hsds.example.org": "must start with",
            # anything that may be user:password is hidden, however malformed
            "user:p@secret@host": "endpoint '***@host'",
            "http:/user:secret@host": "endpoint '***@host'",
            "host/?api_key=secret": "endpoint 'host/?api_key=***'",
            " / ": "no endpoint set",
        }
        with scratch_home():
            for endpoint, expected in cases.items():
                with self.assertRaises(ValueError) as cm:
                    HttpConn(None, endpoint=endpoint)
                self.assertIn(expected, str(cm.exception))
                self.assertNotIn("secret", str(cm.exception))

    def test_entry_points(self):
        # the error reaches the caller as is, and an endpoint passed in wins over HS_ENDPOINT
        with scratch_home(), ready_server() as srv:
            os.environ["HS_ENDPOINT"] = "local"
            for open_it in (lambda: h5pyd.File("/home/u/x.h5", "r"),
                            lambda: h5pyd.Folder("/home/u/"),
                            h5pyd.getServerInfo):
                with self.assertRaises(ValueError) as cm:
                    open_it()
                self.assertIn(DIRECT_MODE, str(cm.exception))
            self.assertEqual(h5pyd.getServerInfo(endpoint=srv.endpoint)["state"], "READY")

    def test_hsconfigure(self):
        # starting from a saved "local" endpoint and api key: the bad endpoint is reported,
        # then what was typed in is tested (not the saved values), shown and saved
        with scratch_home() as (home, _), ready_server() as srv:
            path = os.path.join(home, ".hscfg")
            with open(path, "w") as f:
                f.write("hs_endpoint = local\nhs_api_key = SAVEDKEY\n")
            os.chmod(path, 0o600)
            # answers to: endpoint, username, password, api key, [save?,] quit?
            keep_saved = ["", "", "", "", "N"]                    # nothing changed: no save prompt
            replace = [srv.endpoint, "u", "p", "none", "N", "N"]  # don't save yet
            save = ["", "", "", "", "Y"]                          # saving ends hsconfigure
            answers = keep_saved + replace + save
            out = io.StringIO()

            def answer(prompt):
                out.write(prompt)
                return answers.pop(0)

            with mock.patch.object(hsconfigure, "get_input", side_effect=answer), \
                    mock.patch.object(hsconfigure, "get_secret", side_effect=answer), \
                    contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                hsconfigure.main()

            self.assertEqual(answers, [])
            self.assertIn(DIRECT_MODE, out.getvalue())
            self.assertEqual(len(srv.requests), 2)
            for request in srv.requests:
                self.assertNotIn("api_key", request[2])
            self.assertTrue(out.getvalue().rsplit("API Key [", 1)[1].startswith("None]"))
            with open(path) as f:
                saved = f.read()
            self.assertIn(f"hs_endpoint = {srv.endpoint}\n", saved)
            self.assertIn("hs_api_key = \n", saved)


if __name__ == "__main__":
    unittest.main()
