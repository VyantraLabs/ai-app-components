"""The meetings pack: load it with AIPLANE_PACKS=aiplane_packs.meetings.

CONFIG_PATH is merged into the platform configuration; the rest are plug-ins its recipes name.
"""
from pathlib import Path

from .agenda import AgendaExtractor

CONFIG_PATH = Path(__file__).with_name("config.yaml")
STRUCTURE_EXTRACTORS = {"agenda": AgendaExtractor()}
