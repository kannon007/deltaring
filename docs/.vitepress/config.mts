import { defineConfig } from 'vitepress'

const enDocSidebar = [
  {
    text: 'Introduction',
    collapsed: false,
    items: [
      { text: 'What is DeltaRing', link: '/guide/introduction' },
      { text: 'Benchmarks & Trade-Offs', link: '/guide/benchmarks' },
    ],
  },
  {
    text: 'Getting Started',
    collapsed: false,
    items: [
      { text: 'Quickstart & Installation', link: '/guide/quickstart' },
      { text: 'job.yaml Configuration', link: '/guide/job-yaml-reference' },
    ],
  },
  {
    text: 'Connectors',
    collapsed: false,
    items: [
      { text: 'Overview & Capability Matrix', link: '/guide/connectors' },
      {
        text: 'Databases',
        collapsed: false,
        items: [
          { text: 'PostgreSQL', link: '/connectors/postgres' },
          { text: 'MySQL & MariaDB', link: '/connectors/mysql' },
          { text: 'MongoDB', link: '/connectors/mongodb' },
          { text: 'Oracle, SQL Server & Sidecar', link: '/connectors/oracle-mssql' },
        ],
      },
      {
        text: 'Lakehouse & Files',
        collapsed: false,
        items: [
          { text: 'Apache Iceberg v2', link: '/connectors/iceberg' },
          { text: 'Iceberg REST Catalog', link: '/connectors/iceberg-rest' },
          { text: 'Object Store Files (S3/Local)', link: '/connectors/files' },
        ],
      },
      {
        text: 'OLAP & Cloud Data Warehouses',
        collapsed: false,
        items: [
          { text: 'ClickHouse', link: '/connectors/clickhouse' },
          { text: 'Apache Doris & StarRocks', link: '/connectors/doris-starrocks' },
          { text: 'Google BigQuery', link: '/connectors/bigquery' },
          { text: 'Snowflake', link: '/connectors/snowflake' },
        ],
      },
      {
        text: 'Streaming, Search, Cache & HTTP',
        collapsed: false,
        items: [
          { text: 'Apache Kafka & Schema Registry', link: '/connectors/kafka' },
          { text: 'NATS JetStream', link: '/connectors/nats' },
          { text: 'Elasticsearch & OpenSearch', link: '/connectors/elasticsearch' },
          { text: 'Redis & Valkey', link: '/connectors/redis' },
          { text: 'HTTP Bulk / Webhook', link: '/connectors/http' },
        ],
      },
    ],
  },
  {
    text: 'Transform & Formats',
    collapsed: false,
    items: [
      { text: 'SQL, Privacy, Wasm & Callout', link: '/guide/transform' },
      { text: 'Stream Formats & Type Mapping', link: '/guide/formats' },
    ],
  },
  {
    text: 'Deployment & Operations',
    collapsed: false,
    items: [
      { text: 'Operations & Troubleshooting', link: '/guide/operations' },
      { text: 'CLI Reference', link: '/guide/cli' },
    ],
  },
]

const enBlogSidebar = [
  {
    text: 'Blog & Release Stories',
    items: [
      { text: 'All Articles', link: '/blog/' },
      { text: 'DeltaRing v0.4.0 Release: 16 Pure-Rust Connectors & Upgrades', link: '/blog/deltaring-v0-4-0' },
      { text: 'DeltaRing Benchmarks & Core Architecture', link: '/blog/deltaring-v0-3-0' },
    ],
  },
]

const zhDocSidebar = [
  {
    text: '简介与核心概念',
    collapsed: false,
    items: [
      { text: '什么是 DeltaRing', link: '/zh/guide/introduction' },
      { text: '性能基准与适用边界', link: '/zh/guide/benchmarks' },
    ],
  },
  {
    text: '快速开始',
    collapsed: false,
    items: [
      { text: '快速安装与 3 分钟 Demo', link: '/zh/guide/quickstart' },
      { text: 'job.yaml 全局配置参考', link: '/zh/guide/job-yaml-reference' },
    ],
  },
  {
    text: '连接器参考',
    collapsed: false,
    items: [
      { text: '总览与能力矩阵', link: '/zh/guide/connectors' },
      {
        text: '关系型与文档数据库',
        collapsed: false,
        items: [
          { text: 'PostgreSQL', link: '/zh/connectors/postgres' },
          { text: 'MySQL 与 MariaDB', link: '/zh/connectors/mysql' },
          { text: 'MongoDB', link: '/zh/connectors/mongodb' },
          { text: 'Oracle、SQL Server 与 Sidecar', link: '/zh/connectors/oracle-mssql' },
        ],
      },
      {
        text: '数据湖与对象存储文件',
        collapsed: false,
        items: [
          { text: 'Apache Iceberg v2', link: '/zh/connectors/iceberg' },
          { text: 'Iceberg REST Catalog', link: '/zh/connectors/iceberg-rest' },
          { text: '对象存储与本地文件 (Files)', link: '/zh/connectors/files' },
        ],
      },
      {
        text: 'OLAP 与云数仓',
        collapsed: false,
        items: [
          { text: 'ClickHouse', link: '/zh/connectors/clickhouse' },
          { text: 'Apache Doris 与 StarRocks', link: '/zh/connectors/doris-starrocks' },
          { text: 'Google BigQuery', link: '/zh/connectors/bigquery' },
          { text: 'Snowflake', link: '/zh/connectors/snowflake' },
        ],
      },
      {
        text: '流消息、搜索、缓存与 HTTP',
        collapsed: false,
        items: [
          { text: 'Apache Kafka 与 Schema Registry', link: '/zh/connectors/kafka' },
          { text: 'NATS JetStream', link: '/zh/connectors/nats' },
          { text: 'Elasticsearch 与 OpenSearch', link: '/zh/connectors/elasticsearch' },
          { text: 'Redis 与 Valkey', link: '/zh/connectors/redis' },
          { text: 'HTTP 批量写入 / Webhook', link: '/zh/connectors/http' },
        ],
      },
    ],
  },
  {
    text: '数据转换与编解码',
    collapsed: false,
    items: [
      { text: 'SQL、隐私脱敏、Wasm 与外调', link: '/zh/guide/transform' },
      { text: '流编解码格式与类型映射', link: '/zh/guide/formats' },
    ],
  },
  {
    text: '部署与运维',
    collapsed: false,
    items: [
      { text: '生产部署与常见排障', link: '/zh/guide/operations' },
      { text: 'CLI 命令行参考', link: '/zh/guide/cli' },
    ],
  },
]

const zhBlogSidebar = [
  {
    text: '博客与发布文章',
    items: [
      { text: '全部文章', link: '/zh/blog/' },
      { text: 'DeltaRing v0.4.0 发布说明：16 个纯 Rust 连接器与核心升级', link: '/zh/blog/deltaring-v0-4-0' },
      { text: 'DeltaRing 性能测试报告与核心实现原理', link: '/zh/blog/deltaring-v0-3-0' },
    ],
  },
]

export default defineConfig({
  base: '/deltaring/',
  cleanUrls: true,
  lastUpdated: true,
  srcExclude: [
    'architecture/**',
    'REAL_INTEGRATION_TEST_PLAN.md',
    'REQUIREMENTS_AND_ROADMAP.md',
    'S0_PROFILING_LEDGER.md',
    'SIDECAR_PROTOCOL.md',
  ],

  head: [
    ['meta', { name: 'theme-color', content: '#ea580c' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:site_name', content: 'DeltaRing' }],
    ['meta', { property: 'og:title', content: 'DeltaRing — 1.5M rows/s Single-Binary Rust CDC Engine' }],
    ['meta', { property: 'og:description', content: 'Stream PostgreSQL, MySQL, and 14 more sources to ClickHouse, Apache Iceberg v2, and Cloud DWs in 14–325 MiB RAM. 28.1x faster and 16.7x less RAM than Debezium + Kafka. No Kafka, no Spark, no JVM.' }],
    ['meta', { property: 'og:image', content: 'https://kannon007.github.io/deltaring/images/og-benchmarks.png' }],
    ['meta', { property: 'og:image:width', content: '1200' }],
    ['meta', { property: 'og:image:height', content: '692' }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
    ['meta', { name: 'twitter:title', content: 'DeltaRing — 1.5M rows/s Single-Binary Rust CDC Engine' }],
    ['meta', { name: 'twitter:description', content: '28.1x faster snapshot and 16.7x less peak RAM than Debezium + Kafka in a single Safe Rust binary. 16 pure-Rust connectors. Reproducible benchmarks.' }],
    ['meta', { name: 'twitter:image', content: 'https://kannon007.github.io/deltaring/images/og-benchmarks.png' }],
  ],

  locales: {
    root: {
      label: 'English',
      lang: 'en-US',
      title: 'DeltaRing',
      description: 'Single-binary Safe Rust streaming + batch CDC engine with 16 pure-Rust connectors for Iceberg v2, ClickHouse, Doris/StarRocks, BigQuery, Snowflake, Kafka, and more.',
      themeConfig: {
        nav: [
          { text: 'Benchmarks', link: '/guide/benchmarks', activeMatch: '^/guide/benchmarks' },
          { text: 'Docs', link: '/guide/introduction', activeMatch: '^/guide/(?!connectors|benchmarks)' },
          { text: 'Connectors', link: '/guide/connectors', activeMatch: '^/(guide/connectors|connectors/)' },
          { text: 'Blog', link: '/blog/', activeMatch: '^/blog/' },
          {
            text: 'v0.4.0',
            items: [
              { text: 'Releases', link: 'https://github.com/kannon007/deltaring/releases' },
              { text: 'Changelog', link: 'https://github.com/kannon007/deltaring/blob/main/CHANGELOG.md' },
              { text: 'Production YAML Templates', link: 'https://github.com/kannon007/deltaring/tree/main/examples/jobs' },
              { text: 'Architecture Specs', link: 'https://github.com/kannon007/deltaring/tree/main/docs/architecture' },
            ],
          },
        ],
        sidebar: {
          '/guide/': enDocSidebar,
          '/connectors/': enDocSidebar,
          '/blog/': enBlogSidebar,
        },
        editLink: {
          pattern: 'https://github.com/kannon007/deltaring/edit/main/docs/:path',
          text: 'Edit this page on GitHub',
        },
        footer: {
          message: 'Released under the Apache-2.0 License.',
          copyright: 'Copyright © 2026 DeltaRing Contributors',
        },
      },
    },

    zh: {
      label: '简体中文',
      lang: 'zh-CN',
      link: '/zh/',
      title: 'DeltaRing',
      description: '单二进制 Safe Rust 流批一体 CDC 与有状态计算引擎：免 Kafka、免 Spark、免 JVM，内置 16 个纯 Rust 生产连接器。',
      themeConfig: {
        nav: [
          { text: '性能测试', link: '/zh/guide/benchmarks', activeMatch: '^/zh/guide/benchmarks' },
          { text: '文档', link: '/zh/guide/introduction', activeMatch: '^/zh/guide/(?!connectors|benchmarks)' },
          { text: '连接器', link: '/zh/guide/connectors', activeMatch: '^/zh/(guide/connectors|connectors/)' },
          { text: '博客文章', link: '/zh/blog/', activeMatch: '^/zh/blog/' },
          {
            text: 'v0.4.0',
            items: [
              { text: '版本发布', link: 'https://github.com/kannon007/deltaring/releases' },
              { text: '更新日志', link: 'https://github.com/kannon007/deltaring/blob/main/CHANGELOG.md' },
              { text: '生产 YAML 模板', link: 'https://github.com/kannon007/deltaring/tree/main/examples/jobs' },
              { text: '架构设计文档', link: 'https://github.com/kannon007/deltaring/tree/main/docs/architecture' },
            ],
          },
        ],
        sidebar: {
          '/zh/guide/': zhDocSidebar,
          '/zh/connectors/': zhDocSidebar,
          '/zh/blog/': zhBlogSidebar,
        },
        outline: { label: '本页目录', level: [2, 3] },
        docFooter: { prev: '上一页', next: '下一页' },
        returnToTopLabel: '返回顶部',
        lastUpdated: { text: '最后更新' },
        editLink: {
          pattern: 'https://github.com/kannon007/deltaring/edit/main/docs/:path',
          text: '在 GitHub 上编辑此页',
        },
        footer: {
          message: '基于 Apache-2.0 开源许可协议发布',
          copyright: 'Copyright © 2026 DeltaRing Contributors',
        },
      },
    },
  },

  themeConfig: {
    search: {
      provider: 'local',
    },
    socialLinks: [
      { icon: 'github', link: 'https://github.com/kannon007/deltaring' },
    ],
  },
})
