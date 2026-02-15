from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.exceptions import AirflowFailException
from airflow.models.taskinstance import TaskInstance
from typing import Union
import json, logging

class load_interval:
    DAILY='daily'
    HOURLY = 'hourly'
    MINUTELY = 'minutely'

class load_type:
    FULL = 'full'
    """
    Load the FULL table from the source.
    """
    DELTA = 'delta'
    """
    Load only a part (INCREMENTAL) of the data using a filter in the where statement.
    """

class ingestion_tool:
    @staticmethod
    def print_ingestion_variables_log(
        load_interval:str, start_date_text:str, end_date_text:str,
        source_database:str, source_table:str,
        bucket_name:str, file_path:str, file_name:str,
        destination_schema_or_dataset:str, destination_table:str
    ) -> None:
        logging.info(f'*****************************************')
        logging.info(f'********** CURRENT VARIABLES ************')
        logging.info(f'*****************************************')
        logging.info(f'load_interval={load_interval}')
        logging.info(f'start_date={start_date_text}')
        logging.info(f'end_date={end_date_text}')
        logging.info(f'*****************************************')
        logging.info(f'source_database={source_database}')
        logging.info(f'source_table={source_table}')
        logging.info(f'*****************************************')
        logging.info(f'bucket={bucket_name}')
        logging.info(f'file_path={file_path}')
        logging.info(f'file_name={file_name}')
        logging.info(f'*****************************************')
        logging.info(f'dataset_destination={destination_schema_or_dataset}')
        logging.info(f'table_destination={destination_table}')
        logging.info(f'*****************************************')

    # @overload
    # @staticmethod
    # def get_json_schema_fields(**kwargs) -> str:
    #     path = kwargs.get("path")
    #     file = kwargs.get("file")
    #     json_file = open(f'{path}/schemas/{file}.json', 'r')
    #     schema_fields = json.load(json_file)
    #     json_file.close()
    #     return schema_fields

    @staticmethod
    def get_schema_fields_json(path:str, file_name:str) -> str:
        json_file = open(f'{path}/schemas/{file_name}.json', 'r')
        schema_fields = json.load(json_file)
        json_file.close()
        logging.info(f'*****************************************')
        logging.info(f'schema_fields={schema_fields}')
        logging.info(f'*****************************************')
        return schema_fields

    @staticmethod
    def get_row_count_bigquery(
        conn_id: str,
        location: str,
        destination_dataset: str,
        destination_table: str,
        filter_flag_field:Union[None,str],
        from_date_text: str,
        to_date_text: str
    ):

        bq_hook = BigQueryHook(
            gcp_conn_id=conn_id,
            location=location,
            use_legacy_sql=False,
        )

        query = f"""
        SELECT COUNT(*) as rows_count
        FROM `{destination_dataset}.{destination_table}`
        WHERE {filter_flag_field} between '{from_date_text}' and '{to_date_text}'
        """
        row_count = bq_hook.get_records(query)
        return row_count

    @staticmethod
    def compare_rows_count(
        source_table: str,
        **context
    ):
        task: TaskInstance = context['task_instance']
        row_count_source = task.xcom_pull(task_ids=f'rows_count_source_{source_table}')
        row_count_destination = task.xcom_pull(task_ids=f'rows_count_destination_{source_table}')

        logging.info(f'*****************************************')
        logging.info(f'row_count_source={row_count_source}')
        logging.info(f'row_count_destination={row_count_destination}')
        logging.info(f'*****************************************')

        if row_count_source != row_count_destination:
            message = f'The rows count is different: source: {row_count_source} destination: {row_count_destination}'
            raise AirflowFailException(message)
        else:
            message = f'The rows count is OK: source: {row_count_source} destination: {row_count_destination}'
        return message

