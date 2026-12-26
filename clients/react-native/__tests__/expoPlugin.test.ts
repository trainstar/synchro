import path from 'path';

// eslint-disable-next-line @typescript-eslint/no-require-imports
const withSynchro = require(path.resolve(__dirname, '../app.plugin.js'));

describe('Expo config plugin (app.plugin.js)', () => {
  const samplePodfile = [
    "platform :ios, '17.0'",
    "target 'DemoApp' do",
    '  use_expo_modules!',
    '  use_native_modules!',
    'end',
    '',
  ].join('\n');

  it('injects Synchro and GRDB.swift pods idempotently across repeated prebuilds', () => {
    const once = withSynchro.updatePodfileContents(samplePodfile, { synchroVersion: '0.4.0-rc.5' });
    expect(once).toContain("pod 'Synchro', :git => 'https://github.com/trainstar/synchro.git', :tag => 'v0.4.0-rc.5'");
    expect(once).toContain("pod 'GRDB.swift', :git => 'https://github.com/groue/GRDB.swift.git', :tag => 'v7.8.0'");

    const twice = withSynchro.updatePodfileContents(once, { synchroVersion: '0.4.0-rc.5' });
    expect(twice).toBe(once);
  });

  it('updates local pod path cleanly without duplicating entries', () => {
    const first = withSynchro.updatePodfileContents(samplePodfile, { synchroVersion: '0.4.0-rc.5' });
    const local = withSynchro.updatePodfileContents(first, {
      localSynchroPodPath: '/abs/path/to/Synchro',
    });
    expect(local).toContain("pod 'Synchro', :path => '/abs/path/to/Synchro'");
    expect(local.match(/pod 'Synchro'/g)?.length).toBe(1);
    expect(local.match(/pod 'GRDB\.swift'/g)?.length).toBe(1);
  });

  it('preserves parameterized Ruby native-module invocations without splitting syntax', () => {
    const parameterizedPodfile = [
      "platform :ios, '17.0'",
      "target 'DemoApp' do",
      '  config = use_native_modules!(config_command)',
      'end',
      '',
    ].join('\n');
    const updated = withSynchro.updatePodfileContents(parameterizedPodfile, {
      synchroVersion: '0.4.0-rc.5',
    });
    expect(updated).toContain('  config = use_native_modules!(config_command)\n\n# @trainstar/synchro-react-native start');
  });
});
