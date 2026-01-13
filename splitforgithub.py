import pyarrow.parquet as pq
import os
from time import time

input_file = 'material_contracts.parquet'
target_size_mb = 10
output_dir = 'parts'
output_prefix = 'material_contracts_part'

# Create output directory if it doesn't exist
os.makedirs(output_dir, exist_ok=True)

print("Reading parquet file metadata...")
s = time()

# Read the full table
table = pq.read_table(input_file)
total_rows = len(table)

e = time()
print(f"Read complete in {e-s:.2f} seconds")
print(f"Table has {total_rows:,} rows and {len(table.column_names)} columns")

# Calculate approximate rows per chunk
# We'll do a test write to estimate compression ratio
print("\nCalculating chunk size...")
test_table = table.slice(0, min(1000, total_rows))
test_file = os.path.join(output_dir, 'temp_test.parquet')
pq.write_table(test_table, test_file, compression='zstd', compression_level=22)
test_size = os.path.getsize(test_file)
os.remove(test_file)

bytes_per_row = test_size / len(test_table)
target_bytes = target_size_mb * 1024 * 1024
rows_per_chunk = int(target_bytes / bytes_per_row)

print(f"Estimated {bytes_per_row:.2f} bytes per row (compressed)")
print(f"Target: ~{rows_per_chunk:,} rows per chunk")

# Split and write chunks
print("\nWriting chunks...")
chunk_num = 0
offset = 0

while offset < total_rows:
    chunk_num += 1
    end = min(offset + rows_per_chunk, total_rows)
    
    chunk = table.slice(offset, end - offset)
    output_file = os.path.join(output_dir, f'{output_prefix}_{chunk_num:03d}.parquet')
    
    pq.write_table(
        chunk,
        output_file,
        compression='zstd',
        compression_level=6
    )
    
    file_size = os.path.getsize(output_file)
    print(f"  {output_file}: {len(chunk):,} rows, {file_size / (1024**2):.2f} MB")
    
    offset = end

print(f"\nComplete! Created {chunk_num} chunks in {output_dir}/")

# Summary
total_size = sum(os.path.getsize(os.path.join(output_dir, f'{output_prefix}_{i:03d}.parquet')) 
                 for i in range(1, chunk_num + 1))
print(f"Total size: {total_size / (1024**3):.2f} GB")
print(f"Average chunk size: {total_size / chunk_num / (1024**2):.2f} MB")