from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadDimensionOperator(BaseOperator):

    ui_color = '#80BD9E'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 table="",
                 sql_query="",
                 append_mode=False,
                 *args, **kwargs):

        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql_query = sql_query
        self.append_mode = append_mode

    def execute(self, context):
        self.log.info('LoadDimensionOperator starting')
        
        # Get Redshift connection
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        
        # If not in append mode, clear the table first (truncate-insert pattern)
        if not self.append_mode:
            self.log.info(f"Clearing data from dimension table: {self.table}")
            redshift.run(f"DELETE FROM {self.table}")
        
        # Run the INSERT query to load dimension table
        self.log.info(f"Loading dimension table: {self.table}")
        insert_sql = f"INSERT INTO {self.table} {self.sql_query}"
        redshift.run(insert_sql)
        
        self.log.info(f"LoadDimensionOperator complete for table: {self.table}")