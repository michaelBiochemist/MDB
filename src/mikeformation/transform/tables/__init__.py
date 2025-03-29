from .dyndom_protein import transform as dyndom_protein
from .dyndom_protein_to_movement import transform as dyndom_protein_to_movement
from .psc_protein import transform as psc_protein

transforms = [
    dyndom_protein,
    dyndom_protein_to_movement,
    psc_protein,
]
