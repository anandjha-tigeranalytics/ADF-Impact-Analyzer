import json
import os
import re
from typing import Dict, List, Set, Tuple, Optional
from dataclasses import dataclass
from collections import defaultdict
import argparse
from pathlib import Path

@dataclass
class TableReference:
    """Represents a table or column reference in ADF pipeline"""
    pipeline_name: str
    activity_name: str
    activity_type: str
    table_name: str
    column_name: Optional[str] = None
    reference_type: str = "unknown"  # source, sink, lookup, etc.
    dataset_name: Optional[str] = None

@dataclass
class LineageNode:
    """Represents a node in the data lineage"""
    name: str
    type: str  # table, column, pipeline, activity
    references: List[TableReference]

class ADFPipelineAnalyzer:
    """Analyzes Azure Data Factory pipeline JSON files for table/column dependencies"""
    
    def __init__(self):
        self.pipelines: Dict[str, dict] = {}
        self.table_references: List[TableReference] = []
        self.column_references: List[TableReference] = []
        self.datasets: Dict[str, dict] = {}
        
    def load_pipeline_files(self, directory_path: str) -> None:
        """Load all pipeline JSON files from a directory"""
        path = Path(directory_path)
        
        # Load pipelines
        pipeline_dir = path / "pipeline"
        if pipeline_dir.exists():
            for file_path in pipeline_dir.glob("*.json"):
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        pipeline_data = json.load(f)
                        pipeline_name = file_path.stem
                        self.pipelines[pipeline_name] = pipeline_data
                        print(f"Loaded pipeline: {pipeline_name}")
                except Exception as e:
                    print(f"Error loading pipeline {file_path}: {e}")
        
        # Load datasets
        dataset_dir = path / "dataset"
        if dataset_dir.exists():
            for file_path in dataset_dir.glob("*.json"):
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        dataset_data = json.load(f)
                        dataset_name = file_path.stem
                        self.datasets[dataset_name] = dataset_data
                        print(f"Loaded dataset: {dataset_name}")
                except Exception as e:
                    print(f"Error loading dataset {file_path}: {e}")
    
    def extract_table_name_from_query(self, query: str) -> Set[str]:
        """Extract table names from SQL queries using regex patterns"""
        tables = set()
        
        # Common SQL patterns for table references
        patterns = [
            r'FROM\s+([a-zA-Z_][a-zA-Z0-9_]*\.?[a-zA-Z_][a-zA-Z0-9_]*)',
            r'JOIN\s+([a-zA-Z_][a-zA-Z0-9_]*\.?[a-zA-Z_][a-zA-Z0-9_]*)',
            r'UPDATE\s+([a-zA-Z_][a-zA-Z0-9_]*\.?[a-zA-Z_][a-zA-Z0-9_]*)',
            r'INSERT\s+INTO\s+([a-zA-Z_][a-zA-Z0-9_]*\.?[a-zA-Z_][a-zA-Z0-9_]*)',
            r'DELETE\s+FROM\s+([a-zA-Z_][a-zA-Z0-9_]*\.?[a-zA-Z_][a-zA-Z0-9_]*)',
        ]
        
        query_upper = query.upper()
        for pattern in patterns:
            matches = re.findall(pattern, query_upper, re.IGNORECASE)
            tables.update(matches)
        
        return tables
    
    def extract_column_names_from_query(self, query: str) -> Set[str]:
        """Extract column names from SQL queries"""
        columns = set()
        
        # Pattern to match column names in SELECT statements
        select_pattern = r'SELECT\s+(.*?)\s+FROM'
        match = re.search(select_pattern, query.upper(), re.DOTALL | re.IGNORECASE)
        
        if match:
            select_clause = match.group(1)
            # Split by comma and clean up
            column_parts = [part.strip() for part in select_clause.split(',')]
            for part in column_parts:
                # Remove aliases (AS keyword)
                column = re.sub(r'\s+AS\s+\w+', '', part, flags=re.IGNORECASE)
                # Extract simple column names (avoiding functions)
                if not re.search(r'[()]', column) and column != '*':
                    # Remove table prefixes
                    column_clean = column.split('.')[-1].strip()
                    if column_clean and column_clean.isalnum():
                        columns.add(column_clean)
        
        return columns
    
    def analyze_dataset_reference(self, dataset_ref: dict, pipeline_name: str, 
                                activity_name: str, activity_type: str, ref_type: str) -> None:
        """Analyze dataset reference and extract table/column info"""
        if 'referenceName' in dataset_ref:
            dataset_name = dataset_ref['referenceName']
            
            # Check if we have the dataset definition
            if dataset_name in self.datasets:
                dataset = self.datasets[dataset_name]
                table_name = self.extract_table_name_from_dataset(dataset)
                
                if table_name:
                    ref = TableReference(
                        pipeline_name=pipeline_name,
                        activity_name=activity_name,
                        activity_type=activity_type,
                        table_name=table_name,
                        reference_type=ref_type,
                        dataset_name=dataset_name
                    )
                    self.table_references.append(ref)
    
    def extract_table_name_from_dataset(self, dataset: dict) -> Optional[str]:
        """Extract table name from dataset definition"""
        properties = dataset.get('properties', {})
        type_properties = properties.get('typeProperties', {})
        
        # For SQL datasets
        if 'tableName' in type_properties:
            return type_properties['tableName']
        
        # For other dataset types, try to extract from structure
        if 'structure' in properties:
            # This might be a file-based dataset, use dataset name as table
            return dataset.get('name', 'unknown_table')
        
        return None
    
    def analyze_copy_activity(self, activity: dict, pipeline_name: str) -> None:
        """Analyze copy activity for table and column references"""
        activity_name = activity.get('name', 'unknown_activity')
        
        # Analyze source
        source = activity.get('typeProperties', {}).get('source', {})
        if 'dataset' in activity.get('inputs', [{}])[0]:
            self.analyze_dataset_reference(
                activity['inputs'][0]['dataset'], 
                pipeline_name, activity_name, 'Copy', 'source'
            )
        
        # Check for SQL query in source
        if 'sqlReaderQuery' in source:
            query = source['sqlReaderQuery']
            tables = self.extract_table_name_from_query(query)
            columns = self.extract_column_names_from_query(query)
            
            for table in tables:
                ref = TableReference(
                    pipeline_name=pipeline_name,
                    activity_name=activity_name,
                    activity_type='Copy',
                    table_name=table,
                    reference_type='source_query'
                )
                self.table_references.append(ref)
            
            for column in columns:
                ref = TableReference(
                    pipeline_name=pipeline_name,
                    activity_name=activity_name,
                    activity_type='Copy',
                    table_name='query_based',
                    column_name=column,
                    reference_type='source_query'
                )
                self.column_references.append(ref)
        
        # Analyze sink
        if 'dataset' in activity.get('outputs', [{}])[0]:
            self.analyze_dataset_reference(
                activity['outputs'][0]['dataset'], 
                pipeline_name, activity_name, 'Copy', 'sink'
            )
    
    def analyze_lookup_activity(self, activity: dict, pipeline_name: str) -> None:
        """Analyze lookup activity for table references"""
        activity_name = activity.get('name', 'unknown_activity')
        
        # Analyze source dataset
        source = activity.get('typeProperties', {}).get('source', {})
        if 'dataset' in source:
            self.analyze_dataset_reference(
                source['dataset'], 
                pipeline_name, activity_name, 'Lookup', 'lookup_source'
            )
        
        # Check for SQL query
        if 'sqlReaderQuery' in source:
            query = source['sqlReaderQuery']
            tables = self.extract_table_name_from_query(query)
            columns = self.extract_column_names_from_query(query)
            
            for table in tables:
                ref = TableReference(
                    pipeline_name=pipeline_name,
                    activity_name=activity_name,
                    activity_type='Lookup',
                    table_name=table,
                    reference_type='lookup_query'
                )
                self.table_references.append(ref)
    
    def analyze_stored_procedure_activity(self, activity: dict, pipeline_name: str) -> None:
        """Analyze stored procedure activity"""
        activity_name = activity.get('name', 'unknown_activity')
        type_props = activity.get('typeProperties', {})
        
        if 'storedProcedureName' in type_props:
            proc_name = type_props['storedProcedureName']
            ref = TableReference(
                pipeline_name=pipeline_name,
                activity_name=activity_name,
                activity_type='StoredProcedure',
                table_name=f"sp_{proc_name}",
                reference_type='stored_procedure'
            )
            self.table_references.append(ref)
    
    def analyze_pipeline(self, pipeline_name: str, pipeline_data: dict) -> None:
        """Analyze a single pipeline for table and column references"""
        activities = pipeline_data.get('properties', {}).get('activities', [])
        
        for activity in activities:
            activity_type = activity.get('type', 'Unknown')
            
            if activity_type == 'Copy':
                self.analyze_copy_activity(activity, pipeline_name)
            elif activity_type == 'Lookup':
                self.analyze_lookup_activity(activity, pipeline_name)
            elif activity_type == 'SqlServerStoredProcedure':
                self.analyze_stored_procedure_activity(activity, pipeline_name)
            elif activity_type == 'Script':
                self.analyze_script_activity(activity, pipeline_name)
    
    def analyze_script_activity(self, activity: dict, pipeline_name: str) -> None:
        """Analyze script activity for SQL references"""
        activity_name = activity.get('name', 'unknown_activity')
        type_props = activity.get('typeProperties', {})
        
        # Check for SQL scripts
        if 'scripts' in type_props:
            for script in type_props['scripts']:
                if 'text' in script:
                    script_text = script['text']
                    tables = self.extract_table_name_from_query(script_text)
                    columns = self.extract_column_names_from_query(script_text)
                    
                    for table in tables:
                        ref = TableReference(
                            pipeline_name=pipeline_name,
                            activity_name=activity_name,
                            activity_type='Script',
                            table_name=table,
                            reference_type='script'
                        )
                        self.table_references.append(ref)
    
    def analyze_all_pipelines(self) -> None:
        """Analyze all loaded pipelines"""
        print(f"Analyzing {len(self.pipelines)} pipelines...")
        
        for pipeline_name, pipeline_data in self.pipelines.items():
            self.analyze_pipeline(pipeline_name, pipeline_data)
        
        print(f"Found {len(self.table_references)} table references")
        print(f"Found {len(self.column_references)} column references")
    
    def get_impact_analysis(self, table_name: str, column_name: Optional[str] = None) -> Dict:
        """Generate impact analysis for removing a table or column"""
        impacted_pipelines = set()
        impacted_activities = []
        
        # Check table references
        for ref in self.table_references:
            if ref.table_name.lower() == table_name.lower():
                impacted_pipelines.add(ref.pipeline_name)
                impacted_activities.append(ref)
        
        # Check column references if specified
        if column_name:
            for ref in self.column_references:
                if (ref.table_name.lower() == table_name.lower() and 
                    ref.column_name and ref.column_name.lower() == column_name.lower()):
                    impacted_pipelines.add(ref.pipeline_name)
                    impacted_activities.append(ref)
        
        return {
            'target': f"{table_name}" + (f".{column_name}" if column_name else ""),
            'impacted_pipelines_count': len(impacted_pipelines),
            'impacted_pipelines': list(impacted_pipelines),
            'impacted_activities_count': len(impacted_activities),
            'impacted_activities': impacted_activities,
            'risk_level': self._assess_risk_level(len(impacted_pipelines), len(impacted_activities))
        }
    
    def _assess_risk_level(self, pipeline_count: int, activity_count: int) -> str:
        """Assess risk level based on impact scope"""
        if pipeline_count == 0:
            return "LOW"
        elif pipeline_count <= 2 and activity_count <= 5:
            return "MEDIUM"
        elif pipeline_count <= 5 and activity_count <= 15:
            return "HIGH"
        else:
            return "CRITICAL"
    
    def generate_lineage_report(self, entity_name: str, entity_type: str = "table") -> Dict:
        """Generate lineage report for a specific table or column"""
        lineage = {
            'entity': entity_name,
            'entity_type': entity_type,
            'upstream_dependencies': [],
            'downstream_dependencies': [],
            'pipeline_flow': []
        }
        
        # Find all references to this entity
        relevant_refs = []
        if entity_type == "table":
            relevant_refs = [ref for ref in self.table_references 
                           if ref.table_name.lower() == entity_name.lower()]
        elif entity_type == "column":
            # Assume format is "table.column"
            if '.' in entity_name:
                table_part, column_part = entity_name.split('.', 1)
                relevant_refs = [ref for ref in self.column_references 
                               if (ref.table_name.lower() == table_part.lower() and 
                                   ref.column_name and ref.column_name.lower() == column_part.lower())]
        
        # Categorize references
        for ref in relevant_refs:
            ref_info = {
                'pipeline': ref.pipeline_name,
                'activity': ref.activity_name,
                'activity_type': ref.activity_type,
                'reference_type': ref.reference_type,
                'dataset': ref.dataset_name
            }
            
            if ref.reference_type in ['source', 'lookup_source', 'source_query']:
                lineage['upstream_dependencies'].append(ref_info)
            elif ref.reference_type in ['sink', 'target']:
                lineage['downstream_dependencies'].append(ref_info)
            
            lineage['pipeline_flow'].append(ref_info)
        
        return lineage
    
    def generate_summary_report(self) -> Dict:
        """Generate a summary report of all findings"""
        # Count references by pipeline
        pipeline_table_counts = defaultdict(int)
        pipeline_column_counts = defaultdict(int)
        
        for ref in self.table_references:
            pipeline_table_counts[ref.pipeline_name] += 1
        
        for ref in self.column_references:
            pipeline_column_counts[ref.pipeline_name] += 1
        
        # Get unique tables and columns
        unique_tables = set(ref.table_name for ref in self.table_references)
        unique_columns = set(f"{ref.table_name}.{ref.column_name}" 
                           for ref in self.column_references if ref.column_name)
        
        # Activity type distribution
        activity_types = defaultdict(int)
        for ref in self.table_references:
            activity_types[ref.activity_type] += 1
        
        return {
            'total_pipelines_analyzed': len(self.pipelines),
            'total_table_references': len(self.table_references),
            'total_column_references': len(self.column_references),
            'unique_tables_referenced': len(unique_tables),
            'unique_columns_referenced': len(unique_columns),
            'pipelines_with_most_references': dict(sorted(pipeline_table_counts.items(), 
                                                        key=lambda x: x[1], reverse=True)[:10]),
            'activity_type_distribution': dict(activity_types),
            'all_referenced_tables': sorted(list(unique_tables)),
            'all_referenced_columns': sorted(list(unique_columns))
        }
    
    def export_results(self, output_file: str) -> None:
        """Export analysis results to JSON file"""
        results = {
            'summary': self.generate_summary_report(),
            'table_references': [
                {
                    'pipeline_name': ref.pipeline_name,
                    'activity_name': ref.activity_name,
                    'activity_type': ref.activity_type,
                    'table_name': ref.table_name,
                    'reference_type': ref.reference_type,
                    'dataset_name': ref.dataset_name
                }
                for ref in self.table_references
            ],
            'column_references': [
                {
                    'pipeline_name': ref.pipeline_name,
                    'activity_name': ref.activity_name,
                    'activity_type': ref.activity_type,
                    'table_name': ref.table_name,
                    'column_name': ref.column_name,
                    'reference_type': ref.reference_type,
                    'dataset_name': ref.dataset_name
                }
                for ref in self.column_references
            ]
        }
        
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2, default=str)
        
        print(f"Results exported to {output_file}")

def print_impact_analysis(analysis: Dict) -> None:
    """Pretty print impact analysis results"""
    print(f"\n{'='*60}")
    print(f"IMPACT ANALYSIS FOR: {analysis['target']}")
    print(f"{'='*60}")
    print(f"Risk Level: {analysis['risk_level']}")
    print(f"Impacted Pipelines: {analysis['impacted_pipelines_count']}")
    print(f"Impacted Activities: {analysis['impacted_activities_count']}")
    
    if analysis['impacted_pipelines']:
        print(f"\nImpacted Pipelines:")
        for pipeline in analysis['impacted_pipelines']:
            print(f"  - {pipeline}")
    
    if analysis['impacted_activities']:
        print(f"\nImpacted Activities:")
        for activity in analysis['impacted_activities']:
            print(f"  - {activity.pipeline_name} -> {activity.activity_name} "
                  f"({activity.activity_type}) [{activity.reference_type}]")

def print_lineage_report(lineage: Dict) -> None:
    """Pretty print lineage report"""
    print(f"\n{'='*60}")
    print(f"LINEAGE REPORT FOR: {lineage['entity']} ({lineage['entity_type']})")
    print(f"{'='*60}")
    
    if lineage['upstream_dependencies']:
        print(f"\nUpstream Dependencies:")
        for dep in lineage['upstream_dependencies']:
            print(f"  ← {dep['pipeline']} -> {dep['activity']} ({dep['activity_type']})")
    
    if lineage['downstream_dependencies']:
        print(f"\nDownstream Dependencies:")
        for dep in lineage['downstream_dependencies']:
            print(f"  → {dep['pipeline']} -> {dep['activity']} ({dep['activity_type']})")
    
    if lineage['pipeline_flow']:
        print(f"\nComplete Pipeline Flow:")
        for flow in lineage['pipeline_flow']:
            print(f"  • {flow['pipeline']} -> {flow['activity']} "
                  f"({flow['activity_type']}) [{flow['reference_type']}]")

def print_summary_report(summary: Dict) -> None:
    """Pretty print summary report"""
    print(f"\n{'='*60}")
    print(f"ADF PIPELINE ANALYSIS SUMMARY")
    print(f"{'='*60}")
    print(f"Total Pipelines Analyzed: {summary['total_pipelines_analyzed']}")
    print(f"Total Table References: {summary['total_table_references']}")
    print(f"Total Column References: {summary['total_column_references']}")
    print(f"Unique Tables Referenced: {summary['unique_tables_referenced']}")
    print(f"Unique Columns Referenced: {summary['unique_columns_referenced']}")
    
    print(f"\nActivity Type Distribution:")
    for activity_type, count in summary['activity_type_distribution'].items():
        print(f"  {activity_type}: {count}")
    
    print(f"\nPipelines with Most References:")
    for pipeline, count in list(summary['pipelines_with_most_references'].items())[:5]:
        print(f"  {pipeline}: {count} references")
    
    print(f"\nTop 10 Referenced Tables:")
    for table in summary['all_referenced_tables'][:10]:
        print(f"  - {table}")

def main():
    """Main function to run the ADF analyzer"""
    parser = argparse.ArgumentParser(description='ADF Pipeline Analyzer and Lineage Generator')
    parser.add_argument('--directory', '-d', required=True, 
                       help='Directory containing ADF pipeline JSON files')
    parser.add_argument('--output', '-o', default='adf_analysis_results.json',
                       help='Output file for analysis results')
    parser.add_argument('--impact-table', help='Table name for impact analysis')
    parser.add_argument('--impact-column', help='Column name for impact analysis (use with --impact-table)')
    parser.add_argument('--lineage-entity', help='Entity name for lineage report')
    parser.add_argument('--lineage-type', choices=['table', 'column'], default='table',
                       help='Entity type for lineage report')
    
    args = parser.parse_args()
    
    # Initialize analyzer
    analyzer = ADFPipelineAnalyzer()
    
    # Load pipeline files
    print(f"Loading ADF files from: {args.directory}")
    analyzer.load_pipeline_files(args.directory)
    
    # Analyze pipelines
    analyzer.analyze_all_pipelines()
    
    # Generate summary report
    summary = analyzer.generate_summary_report()
    print_summary_report(summary)
    
    # Export results
    analyzer.export_results(args.output)
    
    # Generate impact analysis if requested
    if args.impact_table:
        impact = analyzer.get_impact_analysis(args.impact_table, args.impact_column)
        print_impact_analysis(impact)
    
    # Generate lineage report if requested
    if args.lineage_entity:
        lineage = analyzer.generate_lineage_report(args.lineage_entity, args.lineage_type)
        print_lineage_report(lineage)

# Example usage functions
def example_usage():
    """Example of how to use the analyzer programmatically"""
    # Initialize analyzer
    analyzer = ADFPipelineAnalyzer()
    
    # Load pipeline files from directory
    analyzer.load_pipeline_files("./adf_pipelines")
    
    # Analyze all pipelines
    analyzer.analyze_all_pipelines()
    
    # Get impact analysis for a specific table
    impact = analyzer.get_impact_analysis("Customer", "email")
    print_impact_analysis(impact)
    
    # Generate lineage report
    lineage = analyzer.generate_lineage_report("Customer.email", "column")
    print_lineage_report(lineage)
    
    # Export results
    analyzer.export_results("analysis_results.json")

if __name__ == "__main__":
    main()