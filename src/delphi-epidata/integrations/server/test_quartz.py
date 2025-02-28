# first party
from delphi.epidata.common.integration_test_base_class import DelphiTestBase


class QuartzTest(DelphiTestBase):
    """Basic integration tests for quartz endpint."""

    def localSetUp(self):
        self.truncate_tables_list = ["quartz"]
        self.role_name = "quartz"

    def test_quartz(self):
        """Basic integration test for quartz endpoint"""
        self.cur.execute(
            "INSERT INTO `quartz`(`location`, `epiweek`, `value`, `num_rows`, `num_devices`) VALUES(%s, %s, %s, %s, %s)",
            ("loc1", "201111", "1", "0", "0"),
        )
        self.cnx.commit()
        response = self.epidata_client.quartz(locations="loc1", epiweeks="201111", auth="quartz_key")
        self.assertEqual(
            response,
            {"epidata": [{"location": "loc1", "epiweek": 201111, "value": 1.0}], "result": 1, "message": "success"},
        )
