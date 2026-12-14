import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

export default defineConfig({
  site: 'https://jasonswindle.github.io',
  base: '/hermes-external-coder/',
  integrations: [
    starlight({
      title: 'external-coder',
      sidebar: [
        { label: 'Install', slug: 'install' },
        { label: 'First job', slug: 'first-job' },
        { label: 'Configuration', slug: 'configuration' },
        { label: 'CLI', slug: 'cli' },
        { label: 'Jobs and receipts', slug: 'jobs-and-receipts' },
        { label: 'Troubleshooting', slug: 'troubleshooting' },
      ],
    }),
  ],
});
