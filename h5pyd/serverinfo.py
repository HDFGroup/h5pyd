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

from __future__ import absolute_import

from .httpconn import HttpConn


def getServerInfo(endpoint=None, username=None, password=None, api_key=None, **kwds):

    """ return server state info """

    # http_conn without a domain; HttpConn takes any argument left as None from the config
    http_conn = HttpConn(None, endpoint=endpoint, username=username, password=password, api_key=api_key)

    http_conn.open()
    rsp = http_conn.GET("/about")
    http_conn.close()

    if rsp.status_code == 400:
        # h5serv uses info for status
        rsp = http_conn.GET("/info")

    if rsp.status_code != 200:
        raise IOError(rsp.status_code, rsp.reason)

    rspJson = rsp.json()

    # mix in client connect info
    rspJson["endpoint"] = endpoint
    if "username" in rspJson:
        rspJson["username"] = rspJson["username"]
    else:
        rspJson["username"] = username
    if not password:
        rspJson["password"] = ""
    else:
        rspJson["password"] = "*" * len(password)

    return rspJson
