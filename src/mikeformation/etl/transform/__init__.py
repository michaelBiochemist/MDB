from mikeformation.utils import Transform

from .dyndom_protein import DyndomProtein
from .dyndom_protein_to_movement import DyndomProteinToMovement
from .psc_protein import PscProtein

transforms: list[Transform] = [
    DyndomProtein,
    DyndomProteinToMovement,
    PscProtein,
]
