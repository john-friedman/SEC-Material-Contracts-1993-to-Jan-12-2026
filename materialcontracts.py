import pyarrow as pa
import pyarrow.parquet as pq
from datamule import Portfolio
from time import time

portfolio = Portfolio('materialcontracts')
# uncomment to download
#portfolio.download_submissions(document_type='EX-10',description='MATERIAL CONTRACTS',provider='datamule-tar')

batch_size = 100
batch = []
output_file = 'material_contracts.parquet'
writer = None

count = 0
errors = 0
s = time()
for sub in portfolio:
    if count % 100 == 0:
        e = time()
        print(f"Processing submission {count}, errors: {errors}, time: {e-s}")
        s = time()
    count += 1
    
    for doc in sub:
        if doc.extension in ['.txt', '.htm', '.html']:
            try:
                text = doc.text
                batch.append({
                    'accession': sub.accession,
                    'filename': doc.path.split('::')[-1].split('/')[-1],
                    'text': text
                })
            except (ValueError, Exception) as e:
                errors += 1
                if errors % 100 == 0:
                    print(f"  Error count: {errors} - Last error: {type(e).__name__}: {str(e)[:100]}")
                continue
            
            if len(batch) >= batch_size:
                # Convert batch to PyArrow table
                table = pa.Table.from_pylist(batch)
                
                if writer is None:
                    # Initialize writer on first batch
                    writer = pq.ParquetWriter(
                        output_file,
                        table.schema,
                        compression='zstd',
                        compression_level=22
                    )
                
                writer.write_table(table)
                batch.clear()
                print(f"  Wrote batch to parquet")

# Write remaining records
if batch:
    table = pa.Table.from_pylist(batch)
    
    if writer is None:
        writer = pq.ParquetWriter(
            output_file,
            table.schema,
            compression='zstd',
            compression_level=22
        )
    
    writer.write_table(table)
    print(f"Wrote final batch of {len(batch)} records")

if writer:
    writer.close()

print(f"Done! Total errors skipped: {errors}")