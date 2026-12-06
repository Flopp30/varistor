"""Strategies of policies: what to handle, when to stop, how long to pause, when to open."""

from varistor.strategies import backoff, rate, stop, trip
from varistor.strategies.backoff import Backoff, BackoffPrefix
from varistor.strategies.classifier import Classifier, on, on_result
from varistor.strategies.rate import Rate, RateState
from varistor.strategies.stop import Stop
from varistor.strategies.trip import Trip, TripState

__all__ = [
    'Backoff',
    'BackoffPrefix',
    'Classifier',
    'Rate',
    'RateState',
    'Stop',
    'Trip',
    'TripState',
    'backoff',
    'on',
    'on_result',
    'rate',
    'stop',
    'trip',
]
