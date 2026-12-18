import { defineConfig } from 'vitepress'

export default defineConfig({
  base: '/deltaring/',
  cleanUrls: true,
  lastUpdated: true,
  srcExclude: [
    'architecture/**',
    'PHASE0_FALSIFICATION.md',
    'PRODUCT_MATURITY_CHECKLIST.md',
    'REAL_INTEGRATION_TEST_PLAN.md',
    'REQUIREMENTS_AND_ROADMAP.md',
    'S0_PROFILING_LEDGER.md',
    'SIDECAR_PROTOCOL.md',
  ],

  head: [
    ['meta', { name: 'theme-color', content: '#ea580c' }],
  ],

  locales: {
    root: {
      label: 'English',
      lang: 'en-US',
      title: 'DeltaRing',
      description: 'Single-binary Safe Rust streaming + batch CDC engine for Apache Iceberg v2, ClickHouse, and Doris/StarRocks.',
      themeConfig: {
        nav: [
          { text: 'Quickstart', link: '/guide/quickstart' },
          { text: 'job.yaml', link: '/guide/job-yaml-reference' },
          { text: 'Connectors', link: '/guide/connectors' },
          { text: 'Operations', link: '/guide/operations' },
          { text: 'Releases', link: 'https://github.com/kannon007/deltaring/releases' },
        ],
        sidebar: [
          {
            text: 'User Guide',
            items: [
              { text: 'Quickstart & Installation', link: '/guide/quickstart' },
              { text: 'job.yaml Reference', link: '/guide/job-yaml-reference' },
              { text: 'Production Connectors', link: '/guide/connectors' },
              { text: 'Operations & Troubleshooting', link: '/guide/operations' },
            ],
          },
          {
            text: 'Repository Links',
            items: [
              { text: 'Production YAML Templates', link: 'https://github.com/kannon007/deltaring/tree/main/examples/jobs' },
              { text: 'Architecture Specs', link: 'https://github.com/kannon007/deltaring/tree/main/docs/architecture' },
              { text: 'Changelog', link: 'https://github.com/kannon007/deltaring/blob/main/CHANGELOG.md' },
            ],
          },
        ],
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
      description: '单二进制 Safe Rust 流批一体 CDC 与有状态计算引擎：免 Kafka、免 Spark、免 JVM 直写 Iceberg v2 / ClickHouse / Doris。',
      themeConfig: {
        nav: [
          { text: '快速上手', link: '/zh/guide/quickstart' },
          { text: 'job.yaml 参考', link: '/zh/guide/job-yaml-reference' },
          { text: '连接器接入', link: '/zh/guide/connectors' },
          { text: '运维排障', link: '/zh/guide/operations' },
          { text: '版本发布', link: 'https://github.com/kannon007/deltaring/releases' },
        ],
        sidebar: [
          {
            text: '使用手册',
            items: [
              { text: '快速安装与 3 分钟 Demo', link: '/zh/guide/quickstart' },
              { text: 'job.yaml 配置参考', link: '/zh/guide/job-yaml-reference' },
              { text: '生产连接器接入指南', link: '/zh/guide/connectors' },
              { text: '生产运维与常见排障', link: '/zh/guide/operations' },
            ],
          },
          {
            text: '仓库链接',
            items: [
              { text: '生产 YAML 模板', link: 'https://github.com/kannon007/deltaring/tree/main/examples/jobs' },
              { text: '架构设计文档', link: 'https://github.com/kannon007/deltaring/tree/main/docs/architecture' },
              { text: '更新日志', link: 'https://github.com/kannon007/deltaring/blob/main/CHANGELOG.md' },
            ],
          },
        ],
        outline: { label: '本页目录' },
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
