"""Reproducible synthetic source-system data for the fictional company
*Noria Industrial Group* (mining haulage, port logistics, distribution and
construction across Morocco).

The generator simulates the business day by day (vehicle state machine), so all
datasets are mutually consistent: fuel transactions follow the tank level,
telemetry follows the operations, maintenance downtime removes activity, etc.
"""
