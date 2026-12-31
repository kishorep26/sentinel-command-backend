"""The event pipeline: outbox -> relay -> Kafka -> projector and live updates.

    request ──┐ one transaction
              ├─ incidents, agents, dispatches   (the change)
              └─ outbox                          (the event describing it)
    relay      reads unpublished outbox rows, publishes them, marks them published
    projector  consumes the topic and keeps `incident_facts` up to date
    live feed  every API process listens to the topic and pushes to its WebSocket clients

Delivery is at-least-once at every hop: the relay may publish an event twice (it can crash
after the broker has the event and before the row is marked), and the projector may see one
twice (it can crash after applying and before committing its offset). Nothing tries to
prevent duplicates; applying an event is idempotent and independent of order instead.
"""
