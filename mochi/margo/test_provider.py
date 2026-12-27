import unittest
import os
import sys
from pymargo.core import Engine, remote, provider


class MyProvider:

    @remote(rpc_name='my_hello_world')
    def hello_world(self, handle):
        handle.respond('Hello World')

    @remote
    def hello_someone(self, handle, firstname, lastname):
        handle.respond(f'Hello {firstname} {lastname}')


class OneWayProvider:

    def __init__(self):
        self.received = None

    @remote(disable_response=True)
    def notify(self, handle, value):
        self.received = value


@provider(service_name='dog')
class MyOtherProvider:

    @remote()
    def bark(self, handle):
        handle.respond('Woof')


@remote(rpc_name='global_hello')
def global_hello_world(handle):
    handle.respond('Global Hello World')


class TestProvider(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        protocol = os.environ.get('MARGO_PROTOCOL', 'na+sm')
        cls.engine = Engine(protocol)

    @classmethod
    def tearDownClass(cls):
        cls.engine.finalize()

    def test_provider_object(self):
        engine = TestProvider.engine
        provider = MyProvider()
        rpcs = engine.register_provider(provider, provider_id=42)
        self.assertIn('my_hello_world', rpcs)
        self.assertIn('hello_someone', rpcs)
        rpcs = engine.register_provider(provider, service_name='abc',
                                        provider_id=43)
        self.assertIn('abc_my_hello_world', rpcs)
        self.assertIn('abc_hello_someone', rpcs)

    def test_disabled_response(self):
        engine = TestProvider.engine
        provider = OneWayProvider()
        rpcs = engine.register_provider(provider, service_name='one_way',
                                        provider_id=46)
        rpc = rpcs['one_way_notify']
        self.assertTrue(rpc.disabled_response())
        self.assertIsNone(rpc.on(engine.address, 46)('Matthieu'))
        # no response to wait for: give the handler a chance to run
        for _ in range(500):
            if provider.received is not None:
                break
            engine.sleep(10)
        self.assertEqual(provider.received, 'Matthieu')

    def test_provider_module(self):
        engine = TestProvider.engine
        provider = sys.modules[__name__]
        rpcs = engine.register_provider(provider, provider_id=45)
        self.assertIn('global_hello', rpcs)

    def test_decorated_provider(self):
        engine = TestProvider.engine
        provider = MyOtherProvider()
        rpcs = engine.register_provider(provider, provider_id=44)
        self.assertIn('dog_bark', rpcs)


if __name__ == '__main__':
    unittest.main()
