import argparse
import logging

from mikeformation.tables import MikeDB
from mikeformation.utils import get_spark

logger = logging.getLogger(__name__)


def runner(args: argparse.Namespace) -> None:
    mike_db = MikeDB()
    mike_db.df_psc_protein.createOrReplaceTempView("psc_protein")
    mike_db.df_dyndom_protein.createOrReplaceTempView("dyndom_protein")
    mike_db.df_dyndom_protein_to_movement.createOrReplaceTempView("dyndom_protein_to_movement")

    spark = get_spark()
    # spark.sql("select * from dyndom_protein_to_movement").show()
    spark.sql(
        """
        SELECT COUNT(DISTINCT dp.family_id)
        FROM dyndom_protein dp
        JOIN dyndom_protein_to_movement dp2m
            ON dp.family_id = left(dp2m.Family_ID, 6)
        JOIN psc_protein psc
            ON (psc.free_form_pdbid) IN (dp2m.conformer_1_pdbid, dp2m.conformer_1_pdbid)
            OR (psc.bound_form_pdbid) IN (dp2m.conformer_1_pdbid, dp2m.conformer_1_pdbid)
            OR dp.protein_name = psc.protein_name
    """
    ).show(vertical=True, truncate=False)
    # import pdb; pdb.set_trace()
