import { docsUrl } from './site';
import { CURRENT, buildInfo, prefixFor } from './versions';
import { DEFAULT_LOCALE } from '../i18n';
import type { Locale } from '../i18n';
import {
  EXAMPLE_DRIVER_PAGE,
  EXAMPLE_DRIVER_README,
  localizedDocPath,
} from '../i18n/locale-registry.ts';

export const REPO = 'https://github.com/0xErwin1/dbflux';

export interface DocsSection {
  readonly id: string;
  readonly title: string;
  /** Collection entry ids, in reading order. */
  readonly entries: readonly string[];
}

/**
 * Reading order for the documentation rail.
 *
 * The repository's `docs/` files carry no ordering metadata, so the sequence is
 * declared here rather than inferred from filenames. An entry listed here but
 * missing from disk is reported at build time by `docsSections()`.
 *
 * Pages that older published versions still ship (`usage` as the full guide,
 * `dashboards_and_audit`, `data_and_privacy`) stay listed so those versions keep
 * filing them; a version without the page simply drops the entry.
 */
export const DOCS_SECTIONS: readonly DocsSection[] = [
  {
    id: 'start',
    title: 'Start here',
    entries: ['install', 'getting_started', 'usage', 'connections', 'connection_diagnostics'],
  },
  {
    id: 'using',
    title: 'Using DBFlux',
    entries: [
      'schema_browser',
      'editor',
      'results',
      'query_plans',
      'table_views',
      'console',
      'key_value',
      'documents',
      'csv_files',
      'parquet_files',
      'spreadsheet_files',
      'query_builder',
      'charts',
      'dashboards',
      'dashboards_and_audit',
    ],
  },
  {
    id: 'configure',
    title: 'Configuring',
    entries: ['settings', 'environments', 'lua', 'data_and_privacy', 'privacy'],
  },
  {
    id: 'integrate',
    title: 'Integrations',
    entries: ['mcp_ai_integration', 'cli', 'headless_server', 'audit'],
  },
  { id: 'reference', title: 'Reference', entries: ['keyboard', 'drivers', 'concepts'] },
  {
    id: 'drivers',
    title: 'Driver reference',
    entries: [
      'drivers/postgres',
      'drivers/mysql',
      'drivers/mssql',
      'drivers/sqlite',
      'drivers/redshift',
      'drivers/clickhouse',
      'drivers/trino',
      'drivers/presto',
      'drivers/mongodb',
      'drivers/redis',
      'drivers/dynamodb',
      'drivers/influxdb',
      'drivers/cloudwatch',
      'drivers/s3',
      'drivers/aws_secrets',
      'drivers/ipc',
    ],
  },
  {
    id: 'contribute',
    title: 'Contributing',
    entries: [
      'contributing',
      'translations',
      'security',
      'trademark',
      'architecture',
      'design_system',
      'ui_automation',
      'driver_authoring',
      'custom_driver_example',
      'driver_rpc_protocol',
      'secret_provider_rpc_protocol',
      'rpc_services_config',
      'release',
    ],
  },
];

/** Display titles for the rail. The markdown H1 stays the page heading. */
export const DOC_TITLES: Readonly<Record<string, string>> = {
  install: 'Installing',
  getting_started: 'Getting started',
  usage: 'Usage guide',
  connections: 'Connecting',
  connection_diagnostics: 'Connection diagnostics',
  schema_browser: 'Schema browser',
  editor: 'Query editor',
  results: 'Results',
  table_views: 'Columns & partitions',
  key_value: 'Key-value browser',
  documents: 'Document collections',
  csv_files: 'CSV & TSV files',
  parquet_files: 'Parquet files',
  spreadsheet_files: 'Spreadsheet files',
  query_builder: 'Visual query builder',
  charts: 'Charts',
  dashboards: 'Dashboards',
  dashboards_and_audit: 'Dashboards & audit',
  settings: 'Settings & hooks',
  environments: 'Environments',
  lua: 'Lua scripting',
  data_and_privacy: 'Data & privacy',
  mcp_ai_integration: 'AI + MCP',
  headless_server: 'Headless server',
  audit: 'Audit events',
  keyboard: 'Keyboard reference',
  drivers: 'Drivers',
  concepts: 'Key concepts',
  driver_authoring: 'Driver authoring',
  custom_driver_example: 'Custom driver example',
  driver_rpc_protocol: 'Driver RPC protocol',
  secret_provider_rpc_protocol: 'Secret provider RPC protocol',
  rpc_services_config: 'RPC services config',
  release: 'Release process',
  architecture: 'Architecture',
  design_system: 'Design system',
  ui_automation: 'UI automation',
  contributing: 'Contributing',
  translations: 'Translations',
  security: 'Security',
  trademark: 'Trademark policy',
  privacy: 'Privacy policy',
  'drivers/postgres': 'PostgreSQL',
  'drivers/mysql': 'MySQL / MariaDB',
  'drivers/mssql': 'SQL Server',
  'drivers/sqlite': 'SQLite',
  'drivers/redshift': 'Amazon Redshift',
  'drivers/clickhouse': 'ClickHouse',
  'drivers/trino': 'Trino',
  'drivers/presto': 'Presto',
  'drivers/turso': 'TursoDB',
  'drivers/duckdb': 'DuckDB',
  'drivers/mongodb': 'MongoDB',
  'drivers/redis': 'Redis',
  'drivers/dynamodb': 'DynamoDB',
  'drivers/influxdb': 'InfluxDB',
  'drivers/cloudwatch': 'CloudWatch',
  'drivers/s3': 'S3',
  'drivers/aws_secrets': 'AWS Secrets',
  'drivers/ipc': 'External RPC drivers',
};

export const docTitle = (id: string): string => DOC_TITLES[id] ?? id;

export const REPO_URL = REPO;

/**
 * Map a repository path to the page that renders it, or to the repository when
 * the site does not host it.
 *
 * `locale` selects the URL prefix for a repository path that does not itself
 * say which locale it belongs to (a driver README, `ARCHITECTURE.md`, or an
 * English `docs/<page>.md`). A path in any registered localized docs directory
 * is unambiguous and resolves to that locale's canonical route id.
 *
 * `versionId` selects the URL's version prefix, matching the version of the
 * page doing the linking (e.g. `nightly` for a link written inside nightly's
 * own documentation). Left unset, it resolves against the current release —
 * correct for the common case, but wrong for a version-exclusive page (a
 * driver only shipped in `nightly`) linking to another page that only exists
 * in that same version.
 *
 * Kept in step with the patterns in `src/content.config.ts`.
 */
export function routeForRepoPath(
  path: string,
  locale: Locale = DEFAULT_LOCALE,
  versionId?: string,
): string {
  const versionPrefix = versionId === undefined ? undefined : prefixFor(versionId);

  const driver = path.match(/^crates\/dbflux_driver_([^/]+)\/README\.md$/);
  if (driver) return docsUrl(`drivers/${driver[1]}`, versionPrefix, locale);

  const doc = localizedDocPath(path);
  if (doc) {
    const routeLocale = doc.locale === DEFAULT_LOCALE ? locale : (doc.locale as Locale);
    return docsUrl(doc.path, versionPrefix, routeLocale);
  }

  if (path === EXAMPLE_DRIVER_README) return docsUrl(EXAMPLE_DRIVER_PAGE, versionPrefix, locale);
  if (path === 'ARCHITECTURE.md') return docsUrl('architecture', versionPrefix, locale);
  if (path === 'CONTRIBUTING.md') return docsUrl('contributing', versionPrefix, locale);
  if (path === 'SECURITY.md') return docsUrl('security', versionPrefix, locale);
  if (path === 'TRADEMARK.md') return docsUrl('trademark', versionPrefix, locale);
  if (path === 'PRIVACY.md') return docsUrl('privacy', versionPrefix, locale);

  return repoBlobUrl(path, versionId);
}

/**
 * A repository file at the revision the reader is reading about.
 *
 * The documentation cites source files the site does not publish, and those
 * citations are only useful if they resolve to the code that version describes.
 * A `main` link read from `/v0.6/` shows a file that may have moved or changed
 * since, so the commit each version was built from is what the URL pins.
 */
export function repoBlobUrl(path: string, versionId: string = CURRENT.id): string {
  const view = path.endsWith('/') ? 'tree' : 'blob';

  return `${REPO}/${view}/${buildInfo(versionId).commit}/${path.replace(/\/$/, '')}`;
}

/**
 * The display title for a repository path, when the site renders it as a page.
 *
 * The docs are written to be read on GitHub, so they link to each other by
 * filename. "See `SETTINGS.md`" is the right sentence in a repository and the
 * wrong one on a documentation site, where the reader has no files.
 */
export function titleForRepoPath(path: string): string | null {
  const driver = path.match(/^crates\/dbflux_driver_([^/]+)\/README\.md$/);
  if (driver) return DOC_TITLES[`drivers/${driver[1]}`] ?? null;

  const doc = localizedDocPath(path);
  if (doc) return DOC_TITLES[doc.path] ?? null;

  if (path === EXAMPLE_DRIVER_README) return DOC_TITLES[EXAMPLE_DRIVER_PAGE] ?? null;
  if (path === 'ARCHITECTURE.md') return DOC_TITLES.architecture ?? null;
  if (path === 'CONTRIBUTING.md') return DOC_TITLES.contributing ?? null;
  if (path === 'SECURITY.md') return DOC_TITLES.security ?? null;
  if (path === 'TRADEMARK.md') return DOC_TITLES.trademark ?? null;
  if (path === 'PRIVACY.md') return DOC_TITLES.privacy ?? null;

  return null;
}
