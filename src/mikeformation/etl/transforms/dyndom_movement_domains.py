import logging
import re

from bs4 import BeautifulSoup
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    ByteType,
    FloatType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

from mikeformation.utils import SparkDataFrame

logger = logging.getLogger(__name__)


class DyndomMovementDomains(SparkDataFrame):
    name = "dyndom_movement_domains"
    schema = StructType(
        [
            StructField(name="ddid", dataType=StringType()),
            StructField(name="domain_id", dataType=ByteType()),
            StructField(name="domain_size", dataType=ShortType()),
            StructField(name="backbone_rmsd", dataType=FloatType()),
            StructField(name="residues", dataType=StringType()),
        ]
    )

    def get_table(html):
        html_parser=BeautifulSoup(html,features="html.parser")
        div = html_parser.find('div',id='domains')
        table = div.find('table')
        return table

    def parse_table(table,ddid):
        parsed_rows = []
        import pdb; pdb.set_trace()
        rows = table.find_all('tr')
        for row in rows:
            row_dict = {'ddid':ddid}
            cells = row.find_all('td')
            row_dict['domain']=int(cells[0].text().strip())
            row_dict['size']=int(cells[1].text().strip())
            row_dict['backbone_rmsd']=float(cells[2].text().strip())
            row_dict['residues']=(cells[3].text
                .strip()
                .replace(' ','')
                .replace('\n','')
                .replace('\xa0',', '))
            parsed_rows.append(row_dict)
        return parsed_rows

    def make(self) -> DataFrame:
        pages = self.source.load("dyndom_movement_raw")

        rows = []
        for page in pages:
            ddid = page['ddid']
            html = page['html']
            parsed_table = parse_table(get_table(html),ddid)
            rows.extend(parsed_table)

        return self.spark.createDataFrame(data=rows, schema=self.schema)
