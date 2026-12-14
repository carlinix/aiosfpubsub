API Reference
=============

.. py:currentmodule:: aiosfpubsub

Client
------

.. autoclass:: SalesforcePubSubClient
    :members:

.. autoclass:: ManagedSubscription
    :members:

.. autoclass:: ReplayMarkerStoragePolicy
    :members:
    :undoc-members:

Authenticators
--------------

.. autoclass:: AuthenticatorBase
    :members:

.. autoclass:: PasswordAuthenticator
    :members:

.. autoclass:: RefreshTokenAuthenticator
    :members:

.. autoclass:: ClientCredentialsAuthenticator
    :members:

.. autoclass:: JWTBearerAuthenticator
    :members:

.. autoclass:: SOAPAuthenticator
    :members:

Replay
------

.. autoclass:: ReplayOption
    :members:
    :undoc-members:

.. autoclass:: ReplayMarkerStorage
    :members:

.. autoclass:: MappingStorage

.. autoclass:: PostgresStorage
    :members: CREATE_TABLE, ensure_table

.. autoclass:: ConstantReplayId

Change Data Capture
-------------------

.. automodule:: aiosfpubsub.cdc

.. py:currentmodule:: aiosfpubsub

.. autofunction:: expand_change_event_header

.. autofunction:: expand_bitmap_fields

.. autofunction:: expand_bitmap

Exceptions
----------

.. automodule:: aiosfpubsub.exceptions

.. py:currentmodule:: aiosfpubsub.exceptions

.. autoexception:: PubSubException
    :members:

.. autoexception:: AuthenticationError
    :members:

.. autoexception:: AuthenticationNetworkError
    :members:

.. autoexception:: ClientError
    :members:

.. autoexception:: ClientInvalidOperation
    :members:

.. autoexception:: PublishError
    :members:

.. autoexception:: SchemaError
    :members:

.. autoexception:: ReplayError
    :members:
