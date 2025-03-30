import os

from mikeformation.utils import (
    Transform,
    check_duplicate_names_in_class_list,
    get_subclasses,
)

transforms: list[Transform] = check_duplicate_names_in_class_list(
    get_subclasses(
        parent_class=Transform,
        target_path=os.path.dirname(__file__),
        target_package=__name__,
    )
)
