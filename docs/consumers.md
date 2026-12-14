# Checking another reader

Compare ordered columns, type widths, null masks and values before comparing metadata. Test an identifier of 9007199254740993 next to a null. Use Arrow-backed pandas dtypes. A float64 round trip can change that identifier. Compare timestamps as integer nanoseconds, including values one nanosecond either side of the q epoch. Compare timezone conventions separately.

Open Arrow files with pyarrow.ipc.open_file and streams with pyarrow.ipc.open_stream. Verify Parquet with a separate reader. Reject precision loss, missing exact-mode metadata, a reordered key list, a shifted tick or a silently added null. Validate empty inputs and dictionary changes between batches. Compare q binary encodings for exact-mode values. Retain the original table schema outside transformed frames.

Pass only trusted in-process Arrow producers to a native extension. Use separate database permissions for ingestion and arbitrary q execution.
