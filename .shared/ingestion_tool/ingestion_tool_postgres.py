from airflow import DAG
from airflow.providers.google.cloud.transfers.postgres_to_gcs import PostgresToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.operators.gcs import GCSDeleteObjectsOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from typing import Any, Union
import os

from pyparsing import Optional

from dags.common.constants.big_query import create_disposition, write_disposition, schema_update_options
from dags.common.ingestion_tool.ingestion_tool import ingestion_tool, load_interval, load_type

# current_date = datetime(2022,7,16)
# updated_at_start = current_date.strftime('%Y-%m-%d')
# updated_at_end = datetime(2022,7,31).strftime('%Y-%m-%d')

# current_date = datetime.strptime(_dag.default_args['start_date'],'%Y-%m-%d %H:%M:%S')
# current_date:datetime = _dag.default_args['start_date']

# current_date = datetime.today().replace(hour=0, minute=0, second=0, microsecond=0)
# current_date = current_date - timedelta(hours=12)

# if _dag.latest_execution_date != None:
#     current_date = _dag.latest_execution_date
#     current_date = current_date - timedelta(hours=12)

class ingestion_tool_postgres:

    _dag:DAG
    _dag_path:str
    _airflow_bucket:str

    _from_date: datetime
    _to_date: datetime
    _from_date_text: str
    _to_date_text: str

    _load_interval:str

    _postgres_conn_id: str
    _source_database:str
    # _source_table:str

    _gcp_conn_id:str
    _bucket_name:str
    # _bucket_location:str
    _file_format:str
    _field_delimiter:str

    year:str
    month:str
    day:str
    hour:str
    minute:str

    # _file_sufix:str
    # _bucket_path:str
    # _file_name:str
    # _bucket_path_file_name:str

    _destination_dataset:str
    _dataset_location:str
    # _destination_table:str
    # _destination_dataset_table:str

    def __init__(
        self,
        dag: DAG,
        dag_path: str,
        airflow_bucket: str,
        load_interval: str,
        postgres_conn_id: str, source_database: str,
        gcp_conn_id: str, bucket_name: str,
        file_format: str, field_delimiter: str,
        destination_dataset: str,
        dataset_location: str,
        from_date: datetime, to_date: datetime
    ):

        self._dag = dag
        self._dag_path = dag_path
        self._airflow_bucket = airflow_bucket

        self._from_date = from_date
        self._to_date = to_date
        self._from_date_text = from_date.strftime('%Y-%m-%d %H:%M:%S')
        self._to_date_text = to_date.strftime('%Y-%m-%d %H:%M:%S')

        self._load_interval = load_interval

        self._postgres_conn_id = postgres_conn_id
        self._source_database = source_database
        # self._source_table = source_table

        self._gcp_conn_id = gcp_conn_id
        self._bucket_name = bucket_name
        # self._bucket_location = bucket_location
        self._file_format = file_format
        self._field_delimiter = field_delimiter

        self._year = self._from_date.strftime('%Y')
        self._month = self._from_date.strftime('%m')
        self._day = self._from_date.strftime('%d')
        self._hour = self._from_date.strftime('%H')
        self._minute = self._from_date.strftime('%M')

        self._destination_dataset = destination_dataset
        self._dataset_location = dataset_location
        # self._destination_table = destination_table
        # self._destination_table = f'test_{self._source_database}_{self._source_table}'
        # self._destination_dataset_table = f'{self._destination_dataset}.{self._destination_table}'

    def __get_bucket_path(self, source_table:str):
        bucket_path = f'{source_table}/{self._load_interval}/year={self._year}/month={self._month}'
        return bucket_path

    def __get_file_name(self, load_type:str, source_table:str):
        file_sufix = self._from_date.strftime('%Y_%m_%d')
        file_name = f'{self._source_database}_{source_table}_{load_type}_{file_sufix}.{self._file_format}'
        return file_name

    # def __get_bucket_path_file_name(self, source_table:str):
    #     file_sufix = self._from_date.strftime('%Y_%m_%d')
    #     bucket_path = f'{source_table}/{self._load_interval}/year={self._year}/month={self._month}'
    #     file_name = f'{self._source_database}_{source_table}_{file_sufix}.{self._file_format}'
    #     return f'{bucket_path}/{file_name}'

    def __get_print_variables_log_task(self, load_type:str, source_table:str, destination_table:str):
        bucket_path = self.__get_bucket_path(source_table)
        file_name = self.__get_file_name(load_type, source_table)
        return PythonOperator(
            dag=self._dag,
            task_id=f'print_variables_log_{source_table}',
            retries=0,
            python_callable=ingestion_tool.print_ingestion_variables_log,
            op_args=[self._load_interval, self._from_date_text, self._to_date_text,
                    self._source_database, source_table,
                    self._bucket_name, bucket_path, file_name,
                    self._destination_dataset, destination_table],
        )

    def __get_postgres_to_storage_task(self, load_type:str, source_table:str, filter_flag_field:Union[None,str]):
        bucket_path = self.__get_bucket_path(source_table)
        file_name = self.__get_file_name(load_type, source_table)
        return PostgresToGCSOperator(
            dag=self._dag,
            task_id=f'extraction_postgres_to_storage_{source_table}',
            retries=0,
            # POSTGRES PARAMS
            postgres_conn_id=self._postgres_conn_id,
            # sql=f'{self._airflow_bucket}{self._dag_path}/queries/{source_table}.sql',
            sql=f'/queries/{source_table}.sql',
            params={
                'from_date': self._from_date_text,
                'to_date': self._to_date_text
            },
            # GCS PARAMS
            gcp_conn_id=self._gcp_conn_id,
            bucket=self._bucket_name,
            filename=f'{bucket_path}/{file_name}',
            export_format=self._file_format,
            field_delimiter=self._field_delimiter
        )

    def __get_storage_to_bigquery_task(
        self,
        load_type: str,
        source_table: str,
        destination_table: str,
        cluster_fields_list: Any,
        partition_field: Any
    ):
        bucket_path = self.__get_bucket_path(source_table)
        file_name = self.__get_file_name(load_type, source_table)
        return GCSToBigQueryOperator(
            dag=self._dag,
            task_id=f'load_storage_to_bigquery_{source_table}',
            retries=0,
            # GCS PARAMS
            gcp_conn_id=self._gcp_conn_id,
            bucket=self._bucket_name,
            source_objects=[f'{bucket_path}/{file_name}'],
            field_delimiter=self._field_delimiter,
            skip_leading_rows=1,
            allow_quoted_newlines=True,
            allow_jagged_rows=False,
            ignore_unknown_values=False,
            # BQ PARAMS
            autodetect=False,
            destination_project_dataset_table=f'{self._destination_dataset}.{destination_table}',
            schema_fields=ingestion_tool.get_schema_fields_json(
                self._dag_path, source_table
                ),
            # schema_object = f'{self._dag_path}/schemas/{source_table}.json',
            # schema_object_bucket = self._airflow_bucket,
            create_disposition=create_disposition.CREATE_IF_NEEDED,
            write_disposition=write_disposition.WRITE_APPEND,
            schema_update_options=[schema_update_options.ALLOW_FIELD_ADDITION],
            cluster_fields=cluster_fields_list,
            time_partitioning=partition_field,
            # max_id_key='id'
        )

    # delete_gcs_file = GCSDeleteObjectsOperator(
    #     task_id='delete_gcs_file',
    #     gcp_conn_id=gcp_conn_id,
    #     bucket_name=bucket_name,
    #     objects=[bucket_path_and_file_name],
    # )

    # @staticmethod
    def __get_row_count_postgres(self, source_table: str, filter_flag_field:Union[None,str]):

        postgres_hook = PostgresHook(
            postgres_conn_id=self._postgres_conn_id
        )

        query = f"""SELECT COUNT(*) as rows_count
        FROM {source_table}
        WHERE {filter_flag_field} between '{self._from_date_text}' and '{self._to_date_text}'"""

        row_count = postgres_hook.get_records(query)
        return row_count

    def __get_rows_count_source_task(self, source_table: str, filter_flag_field:Union[None,str]):
        return PythonOperator(
            dag=self._dag,
            task_id=f'rows_count_source_{source_table}',
            retries=0,
            python_callable=self.__get_row_count_postgres,
            op_args=[
                source_table,
                filter_flag_field
            ]
        )

    def __get_rows_count_destination_task(self, source_table: str, destination_table: str, filter_flag_field:Union[None,str]):
        return PythonOperator(
            dag=self._dag,
            task_id=f'rows_count_destination_{source_table}',
            retries=0,
            python_callable=ingestion_tool.get_row_count_bigquery,
            op_args=[
                self._gcp_conn_id,
                self._dataset_location,
                self._destination_dataset,
                destination_table,
                filter_flag_field,
                self._from_date_text,
                self._to_date_text,
            ]
        )

    def __get_compare_rows_count_task(self, source_table: str):
        return PythonOperator(
            dag=self._dag,
            task_id=f'compare_rows_count_{source_table}',
            retries=0,
            provide_context=True,
            python_callable=ingestion_tool.compare_rows_count,
            op_args=[
                source_table
            ]
        )

    def get_tasks_flow(
        self,
        load_type: str,
        source_table: str,
        destination_table: str,
        filter_flag_field: Union[str, None],
        cluster_fields_list: Any,
        partition_config: Any,
    ):
        """
        :param filter_flag_field: The field that will be used in the where statement to perform DELTA/INCREMENTAL loads.
        """
        print_variables_log = self.__get_print_variables_log_task(
            load_type, source_table, destination_table
        )

        postgres_to_storage = self.__get_postgres_to_storage_task(
            load_type, source_table, filter_flag_field
        )

        storage_to_bigquery = self.__get_storage_to_bigquery_task(
            load_type, source_table, destination_table, cluster_fields_list, partition_config
        )

        row_count_source = self.__get_rows_count_source_task(
            source_table, filter_flag_field
        )

        row_count_destination = self.__get_rows_count_destination_task(
            source_table, destination_table, filter_flag_field
        )

        compare_row_count_postgres_vs_bigquery = self.__get_compare_rows_count_task(
            source_table
        )

        return print_variables_log >> postgres_to_storage >> storage_to_bigquery \
            >> row_count_source >> row_count_destination >> compare_row_count_postgres_vs_bigquery

