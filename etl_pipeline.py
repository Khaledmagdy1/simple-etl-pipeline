"""
Simple ETL Pipeline for Data Processing
Author: Khaled Magdy
Description: Extract, Transform, and Load pipeline for processing sales data
Version 2
"""

import json
import csv
from datetime import datetime
from typing import List, Dict


class ETLPipeline:
    """A simple ETL pipeline for processing sales data"""
    
    def __init__(self):
        self.raw_data = []
        self.transformed_data = []
    
    def extract(self, source_file: str = None) -> List[Dict]:
        """
        Extract: Read data from source
        In production, this could read from databases, APIs, or files
        For this demo, we'll use sample data
        """
        print("=" * 50)
        print("EXTRACT PHASE: Reading data from source...")
        print("=" * 50)
        
        # Sample sales data
        self.raw_data = [
            {"id": 1, "product": "Laptop", "price": "1200.50", "quantity": "2", "date": "2024-01-15"},
            {"id": 2, "product": "Mouse", "price": "25.99", "quantity": "5", "date": "2024-01-16"},
            {"id": 3, "product": "Keyboard", "price": "75.00", "quantity": "3", "date": "2024-01-17"},
            {"id": 4, "product": "Monitor", "price": "350.75", "quantity": "1", "date": "2024-01-18"},
            {"id": 5, "product": "Headphones", "price": "89.99", "quantity": "4", "date": "2024-01-19"},
        ]
        
        print(f"✓ Extracted {len(self.raw_data)} records")
        print(f"✓ Sample record: {self.raw_data[0]}")
        return self.raw_data
    
    def transform(self) -> List[Dict]:
        """
        Transform: Clean and process the data
        - Convert string numbers to appropriate types
        - Calculate total revenue per item
        - Add processed timestamp
        - Format dates
        """
        print("\n" + "=" * 50)
        print("TRANSFORM PHASE: Cleaning and processing data...")
        print("=" * 50)
        
        self.transformed_data = []
        
        for record in self.raw_data:
            # Convert data types
            price = float(record['price'])
            quantity = int(record['quantity'])
            
            # Calculate total revenue
            total_revenue = price * quantity
            
            # Create transformed record
            transformed_record = {
                "transaction_id": record['id'],
                "product_name": record['product'].upper(),
                "unit_price": round(price, 2),
                "quantity_sold": quantity,
                "total_revenue": round(total_revenue, 2),
                "transaction_date": record['date'],
                "processed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
            
            self.transformed_data.append(transformed_record)
        
        print(f"✓ Transformed {len(self.transformed_data)} records")
        print(f"✓ Sample transformed record:")
        print(f"  {json.dumps(self.transformed_data[0], indent=2)}")
        
        return self.transformed_data
    
    def load(self, output_file: str = "output_sales_data.json") -> None:
        """
        Load: Write processed data to destination
        In production, this could write to databases, data warehouses, or APIs
        For this demo, we'll write to JSON and CSV files
        """
        print("\n" + "=" * 50)
        print("LOAD PHASE: Writing data to destination...")
        print("=" * 50)
        
        # Write to JSON file
        json_file = output_file
        with open(json_file, 'w') as f:
            json.dump(self.transformed_data, f, indent=2)
        print(f"✓ Data written to {json_file}")
        
        # Write to CSV file
        csv_file = output_file.replace('.json', '.csv')
        if self.transformed_data:
            with open(csv_file, 'w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=self.transformed_data[0].keys())
                writer.writeheader()
                writer.writerows(self.transformed_data)
            print(f"✓ Data written to {csv_file}")
        
        # Print summary statistics
        self._print_summary()
    
    def _print_summary(self) -> None:
        """Print summary statistics of the processed data"""
        print("\n" + "=" * 50)
        print("ETL SUMMARY STATISTICS")
        print("=" * 50)
        
        total_revenue = sum(record['total_revenue'] for record in self.transformed_data)
        total_items_sold = sum(record['quantity_sold'] for record in self.transformed_data)
        
        print(f"Total Records Processed: {len(self.transformed_data)}")
        print(f"Total Revenue: ${total_revenue:,.2f}")
        print(f"Total Items Sold: {total_items_sold}")
        print(f"Average Transaction Value: ${total_revenue/len(self.transformed_data):,.2f}")
        print("=" * 50)
    
    def run(self, source_file: str = None, output_file: str = "output_sales_data.json") -> None:
        """
        Run the complete ETL pipeline
        """
        print("\n" + "🚀 " * 10)
        print("ETL PIPELINE STARTED")
        print("🚀 " * 10 + "\n")
        
        try:
            # Execute ETL phases
            self.extract(source_file)
            self.transform()
            self.load(output_file)
            
            print("\n" + "✅ " * 10)
            print("ETL PIPELINE COMPLETED SUCCESSFULLY")
            print("✅ " * 10 + "\n")
            
        except Exception as e:
            print(f"\n❌ ETL Pipeline failed: {str(e)}")
            raise


def main():
    """Main function to run the ETL pipeline"""
    # Create ETL pipeline instance
    pipeline = ETLPipeline()
    
    # Run the pipeline
    pipeline.run()


if __name__ == "__main__":
    main()
