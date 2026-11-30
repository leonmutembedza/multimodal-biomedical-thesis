const dashboardHost = window.location.hostname;
const dicomWebRoot = `${window.location.protocol}//${dashboardHost}:5173/dicom-web`;

window.config = {
  routerBasename: '/',
  showStudyList: false,
  extensions: [],
  modes: [],
  dataSources: [
    {
      namespace: '@ohif/extension-default.dataSourcesModule.dicomweb',
      sourceName: 'thesis-local',
      configuration: {
        friendlyName: 'Local thesis image previews',
        name: 'thesis-local',
        qidoRoot: dicomWebRoot,
        wadoRoot: dicomWebRoot,
        wadoUriRoot: dicomWebRoot,
        qidoSupportsIncludeField: true,
        imageRendering: 'wadors',
        thumbnailRendering: 'wadors',
        enableStudyLazyLoad: false,
        supportsFuzzyMatching: false,
        supportsWildcard: false,
        dicomUploadEnabled: false,
        bulkDataURI: {
          enabled: true,
          relativeResolution: 'studies',
        },
      },
    },
  ],
  defaultDataSourceName: 'thesis-local',
};
