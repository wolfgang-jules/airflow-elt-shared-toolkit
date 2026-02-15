class create_disposition:
    """
    Optional. Specifies the action that occurs if the destination table already exists. Default (CREATE_IF_NEEDED)
    """
    CREATE_IF_NEEDED = "CREATE_IF_NEEDED"
    """
    If the table does not exist, BigQuery creates the table..
    """
    CREATE_NEVER = "CREATE_NEVER"
    """
    The table must already exist. If it does not, a 'notFound' error is returned in the job result.
    """

class write_disposition:
    """
    Optional. Specifies the action that occurs if the destination table already exists.  Default (WRITE_EMPTY)
    """
    WRITE_EMPTY = "WRITE_EMPTY"
    """
    If the table already exists and contains data, a 'duplicate' error is returned in the job result.
    """
    WRITE_TRUNCATE = "WRITE_TRUNCATE"
    """
    If the table already exists, BigQuery overwrites the table data and uses the schema from the query result.
    """
    WRITE_APPEND = "WRITE_APPEND"
    """
    If the table already exists, BigQuery appends the data to the table.
    """

class schema_update_options:
    ALLOW_FIELD_ADDITION = 'ALLOW_FIELD_ADDITION'
    """
    allow adding a nullable field to the schema.
    """
    ALLOW_FIELD_RELAXATION = "ALLOW_FIELD_RELAXATION"
    """
    allow relaxing a required field in the original schema to nullable.
    """