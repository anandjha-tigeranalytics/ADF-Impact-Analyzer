import argparse
import json
import logging
from pathlib import Path
from .analyzer import ADFImpactAnalyzer

logger = logging.getLogger(__name__)

def main():
    p = argparse.ArgumentParser(description='ADF Impact Analyzer')
    p.add_argument('--directory', '-d', required=True, help='Path to ADF export root (contains pipeline/ and dataset/ folders)')
    p.add_argument('--output', '-o', default='results.json', help='Output JSON file')
    p.add_argument('--verbose', '-v', action='store_true')
    p.add_argument('--sample-table', '-t', help='Optional: focus on a specific table name (for impact search)')
    args = p.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO)
    analyzer = ADFImpactAnalyzer(Path(args.directory))
    results = analyzer.run()

    if args.sample_table:
        results = [r for r in results if args.sample_table.lower() in json.dumps(r).lower()]

    with open(args.output, 'w', encoding='utf8') as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    logger.info('Wrote %d results to %s', len(results), args.output)

if __name__ == '__main__':
    main()
