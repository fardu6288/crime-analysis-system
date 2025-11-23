#!/usr/bin/env python3
import sys
import csv

# Read from STDIN
reader = csv.reader(sys.stdin)
header = next(reader)  # Skip header

for row in reader:
    try:
        if len(row) > 0:
            # Extract relevant fields (adjust indices based on your data)
            crime_type = row[1] if len(row) > 1 else "Unknown"
            location = row[3] if len(row) > 3 else "Unknown"
            
            # Emit key-value pairs
            print(f"{crime_type}\t1")
            print(f"location_{location}\t1")
            
    except Exception as e:
        continue
