# encoding: utf-8
import asyncio
import logging

from kaspad.KaspadClient import KaspadClient

# poetry run python -m grpc_tools.protoc -I./protos --python_out=. --grpc_python_out=. ./protos/rpc.proto ./protos/messages.proto
from kaspad.KaspadThread import KaspadCommunicationError

_logger = logging.getLogger(__name__)


class KaspadMultiClient(object):
    def __init__(self, hosts: list[str]):
        self.kaspads = [KaspadClient(*h.split(":")) for h in hosts]

    def __get_kaspad(self):
        for k in self.kaspads:
            if k.is_utxo_indexed and k.is_synced:
                return k

    async def initialize_all(self):
        tasks = [asyncio.create_task(k.ping()) for k in self.kaspads]

        for t in tasks:
            await t

    async def request(self, command, params=None, timeout=5):
        client = self.__get_kaspad()
        if client is None:
            await self.initialize_all()
            client = self.__get_kaspad()
            if client is None:
                raise Exception("No synced kaspad client available")
        try:
            return await client.request(command, params, timeout=timeout)
        except KaspadCommunicationError:
            await self.initialize_all()
            client = self.__get_kaspad()
            if client is None:
                raise Exception("No synced kaspad client available after re-init")
            return await client.request(command, params, timeout=timeout)

    async def notify(self, command, params, callback):
        client = self.__get_kaspad()
        if client is None:
            raise Exception("No synced kaspad client available")
        return await client.notify(command, params, callback)
