% this function creates maps of variables, and is adapted by Claude from Gabriel Ahlfeldt's code

function RESULT = MSOAMAPIT(shapefile, places, variable, name, folder, filename, varargin)
%MSOAMAPIT  Choropleth map of an MSOA-level variable on an ONS MSOA shapefile.
%
%   RESULT = MSOAMAPIT(SHAPEFILE, PLACES, VARIABLE, NAME, FOLDER, FILENAME)
%
%   Merges a vector of MSOA-level outcomes onto an MSOA shapefile *by MSOA
%   code*, classifies the outcome into colour categories, draws the map and
%   saves it as a PNG.
%
%   Required inputs
%       SHAPEFILE : path to the .shp file, e.g. 'MSOA_2011_EW_BGC_V3.shp'
%       PLACES    : n-by-1 string array / cellstr / char matrix of MSOA codes
%                   (e.g. 'E02000001'), one per element of VARIABLE
%       VARIABLE  : n-by-1 numeric vector of outcomes (e.g. log_amenity)
%       NAME      : map title
%       FOLDER    : folder in which to save the PNG ('' or [] = current folder)
%       FILENAME  : filename without extension; leave empty (or set
%                   'Save',false) to draw the map without writing a file
%
%   Optional name/value pairs
%       'IDField'      code field in the shapefile      (default 'MSOA11CD')
%       'NumClasses'   number of colour categories      (default 10)
%       'Method'       'quantile' | 'equal' | 'jenks'   (default 'quantile')
%       'Colormap'     K-by-3 RGB matrix                (default yellow->red)
%       'MissingColor' colour for unmatched polygons    (default light grey)
%       'EdgeColor'    polygon border colour            (default [.75 .75 .75])
%       'LineWidth'    polygon border width             (default 0.1)
%       'Resolution'   output DPI                       (default 600)
%       'FigureSize'   [left bottom width height] px    (default [100 100 800 1000])
%       'JenksSample'  max obs used for Jenks breaks    (default 2000)
%       'Note'         custom text at bottom of map      (default '')
%       'Save'         write the PNG to disk            (default true)
%
%   Output
%       RESULT : struct with the class breaks, the code field used, match
%                counts, the list of unmatched codes, the output path and
%                the figure handle.
%
%   Example
%       RESULT = MSOAMAPIT('MSOA_2011_EW_BGC_V3.shp', places, log_amenity, ...
%                   'Log amenity index', 'output', 'log_amenity');
%
%   Notes
%     * Polygons in the shapefile with no matching code in PLACES are drawn
%       in MissingColor rather than being dropped, so you can see immediately
%       whether the merge worked (Wales is a common casualty if your sample
%       is England only).
%     * 'quantile' is the default because the Jenks routine is O(n^2 * K);
%       with ~7,200 MSOAs it is slow, hence the 'JenksSample' option, which
%       computes the breaks on an evenly spaced subsample of the sorted data.
%     * Requires the Mapping Toolbox (shaperead / mapshow / makesymbolspec),
%       as does the Ahlfeldt code this is based on.
%
%   Based on GRIDMAPIT by Gabriel M. Ahlfeldt (MRRH2018 toolkit), extended to
%   merge on an ID field rather than on row order.
 
%% ---------------------------------------------------------------- options
ip = inputParser;
ip.addParameter('IDField',      'MSOA11CD');
ip.addParameter('NumClasses',   10,   @(x) isnumeric(x) && isscalar(x) && x >= 2);
ip.addParameter('Method',       'quantile', @(x) any(strcmpi(char(x), {'quantile','equal','jenks'})));
ip.addParameter('Colormap',     [],   @(x) isempty(x) || (isnumeric(x) && size(x,2) == 3));
ip.addParameter('MissingColor', [0.85 0.85 0.85]);
ip.addParameter('EdgeColor',    [0.75 0.75 0.75]);
ip.addParameter('LineWidth',    0.1);
ip.addParameter('Resolution',   600);
ip.addParameter('FigureSize',   [100 100 800 1000]);
ip.addParameter('JenksSample',  2000);
ip.addParameter('Subset',       []);   % codes to keep, or logical over the shapefile
ip.addParameter('XLim',         []);   % axis limits in BNG metres (EPSG:27700)
ip.addParameter('YLim',         []);
ip.addParameter('Note',         '', @(x) ischar(x) || (isstring(x) && isscalar(x)));
ip.addParameter('Save',         true, @(x) isscalar(x) && (islogical(x) || isnumeric(x)));
ip.parse(varargin{:});
opt = ip.Results;
 
K = round(opt.NumClasses);
 
if nargin < 4 || isempty(name),     name = '';                   end
if nargin < 5,                      folder = '';                 end
if nargin < 6,                      filename = '';               end
 
% The map is saved unless 'Save' is false or no filename was supplied
doSave = logical(opt.Save) && ~isempty(filename);
if isempty(folder), folder = pwd; end
 
% Colormap: default is the yellow -> red ramp used in the Ahlfeldt code
if isempty(opt.Colormap)
    cmap = [ones(K,1), linspace(1,0,K)', zeros(K,1)];
    cmap(end,:) = [0.9 0 0];                % slightly lighter red at the top
else
    cmap = opt.Colormap;
    if size(cmap,1) ~= K                    % resample to K rows
        cmap = interp1(linspace(0,1,size(cmap,1)), cmap, linspace(0,1,K)');
    end
end
cmap = min(max(cmap,0),1);
 
%% ------------------------------------------------------------ tidy inputs
places   = string(places);  places = places(:);
places   = upper(strtrim(places));
variable = double(variable(:));
 
if numel(places) ~= numel(variable)
    error('MSOAMAPIT:sizeMismatch', ...
        'PLACES has %d elements but VARIABLE has %d.', numel(places), numel(variable));
end
 
if numel(unique(places)) < numel(places)
    warning('MSOAMAPIT:dupCodes', ...
        'PLACES contains duplicate codes; the first occurrence of each is used.');
end
 
%% ------------------------------------------------------------- shapefile
SHAPE  = shaperead(char(shapefile));
nShp   = numel(SHAPE);
flds   = fieldnames(SHAPE);
 
idField = char(opt.IDField);
if ~any(strcmp(flds, idField))
    hit = find(~cellfun(@isempty, regexpi(flds, '^MSOA\d*CD$', 'once')), 1);
    if isempty(hit)
        hit = find(~cellfun(@isempty, regexpi(flds, 'CD$', 'once')), 1);
    end
    if isempty(hit)
        error('MSOAMAPIT:noIDField', ...
            'No MSOA code field found. Shapefile fields are: %s', strjoin(flds', ', '));
    end
    idField = flds{hit};
    warning('MSOAMAPIT:idField', ...
        'Field "%s" not found; using "%s" instead.', char(opt.IDField), idField);
end
 
shpCodes = string({SHAPE.(idField)}');
shpCodes = upper(strtrim(shpCodes));
 
%% ------------------------------------------------------------- the merge
[tf, loc] = ismember(shpCodes, places);
vals = nan(nShp,1);
vals(tf) = variable(loc(tf));
vals(isinf(vals)) = NaN;                    % +/-Inf cannot be classified
 
unmatchedCodes = setdiff(places, shpCodes);
 
fprintf('MSOAMAPIT: matched %d of %d shapefile polygons on %s.\n', sum(tf), nShp, idField);
if ~isempty(unmatchedCodes)
    fprintf('MSOAMAPIT: %d supplied code(s) not found in the shapefile (e.g. %s).\n', ...
        numel(unmatchedCodes), strjoin(cellstr(unmatchedCodes(1:min(3,end)))', ', '));
end
if ~any(tf)
    error('MSOAMAPIT:noMatch', ...
        ['Nothing matched. Check that PLACES holds codes like "E02000001" ' ...
         'and that the shapefile field "%s" is the right one.'], idField);
end
 
% Optional geographic subset (applied before the breaks are computed, so the
% classification reflects the distribution within the subset)
if ~isempty(opt.Subset)
    if islogical(opt.Subset)
        keep = opt.Subset(:);
    else
        keep = ismember(shpCodes, upper(strtrim(string(opt.Subset(:)))));
    end
    SHAPE = SHAPE(keep); vals = vals(keep); shpCodes = shpCodes(keep);
    nShp  = numel(SHAPE);
    fprintf('MSOAMAPIT: subset to %d polygons.\n', nShp);
end
 
v = vals(~isnan(vals));
 
%% ---------------------------------------------------------- class breaks
% breaks(k) is the upper bound of class k; breaks(K) = max of the data
switch lower(char(opt.Method))
    case 'quantile'
        sv = sort(v);
        idx = max(ceil((1:K)'/K * numel(sv)), 1);
        breaks = sv(idx);
    case 'equal'
        breaks = min(v) + (1:K)'/K * (max(v) - min(v));
    case 'jenks'
        breaks = jenks(subsampleSorted(v, opt.JenksSample), K);
end
breaks    = breaks(:);
breaks(K) = max(v);
 
if any(diff(breaks) <= 0)
    warning('MSOAMAPIT:tiedBreaks', ...
        'Some class breaks are tied; one or more colour classes will be empty.');
end
 
% Category 0 ... K-1, as in the Ahlfeldt symbolspec convention
catID = nan(nShp,1);
ok    = ~isnan(vals);
catID(ok) = sum(vals(ok) > breaks(1:end-1)', 2);
 
catCell = num2cell(catID);
[SHAPE.Category] = catCell{:};
 
%% ------------------------------------------------------------------- map
fig = figure('Color','w','Position',opt.FigureSize);
ax  = axes(fig); hold(ax,'on');
 
if any(~ok)                                  % unmatched polygons first
    mapshow(ax, SHAPE(~ok), 'DisplayType','polygon', ...
        'FaceColor', opt.MissingColor, ...
        'EdgeColor', opt.EdgeColor, 'LineWidth', opt.LineWidth);
end
 
colorRange = makesymbolspec('Polygon', ...
    {'Category', [0 K-1], 'FaceColor', cmap}, ...
    {'Default', 'EdgeColor', opt.EdgeColor, 'LineWidth', opt.LineWidth});
 
mapshow(ax, SHAPE(ok), 'SymbolSpec', colorRange);
 
axis(ax, 'equal'); axis(ax, 'off');
if ~isempty(opt.XLim), xlim(ax, opt.XLim); end
if ~isempty(opt.YLim), ylim(ax, opt.YLim); end
 
% Colour bar with equal-sized intervals, one per class
colormap(ax, cmap);
caxis(ax, [0 K]);
hcb = colorbar(ax);
tickLabels = cell(1,K);
for k = 1:K
    if k == 1
        lo = min(v);
    else
        lo = breaks(k-1);
    end
    tickLabels{k} = sprintf('%.2f to %.2f', lo, breaks(k));
end
set(hcb, 'Ticks', 0.5:1:K-0.5, 'TickLabels', tickLabels);
set(get(hcb,'Title'), 'String', 'Value');
 
if ~isempty(name), title(ax, name, 'Interpreter', 'none'); end
if strlength(string(opt.Note)) > 0
    annotation(fig, 'textbox', [0.05 0.01 0.9 0.06], ...
        'String', char(opt.Note), 'EdgeColor', 'none', 'Interpreter', 'none', ...
        'HorizontalAlignment', 'center', 'VerticalAlignment', 'middle');
end
 
%% ------------------------------------------------------------------ save
if doSave
    if ~exist(folder, 'dir'), mkdir(folder); end
    outputFile = fullfile(folder, [char(filename) '.png']);
    if exist('exportgraphics','file') == 2
        exportgraphics(fig, outputFile, 'Resolution', opt.Resolution);
    else
        print(fig, outputFile, '-dpng', sprintf('-r%d', opt.Resolution));
    end
    msg = 'Map generated and saved';
else
    outputFile = '';
    msg = 'Map generated (not saved)';
end
 
RESULT = struct( ...
    'Message',        msg, ...
    'OutputFile',     outputFile, ...
    'IDField',        idField, ...
    'Breaks',         breaks, ...
    'Method',         lower(char(opt.Method)), ...
    'NumMatched',     sum(tf), ...
    'NumPolygons',    nShp, ...
    'UnmatchedCodes', unmatchedCodes, ...
    'Figure',         fig);
end
 
%% ======================================================== helper functions
function s = subsampleSorted(v, m)
% Evenly spaced (deterministic) subsample of the sorted data, to keep the
% O(n^2 * K) Jenks routine tractable with ~7,200 MSOAs.
v = sort(v(:));
if numel(v) <= m
    s = v;
else
    s = v(round(linspace(1, numel(v), m)));
end
end
 
function breaks = jenks(data, numCategories)
% JENKS Jenks natural breaks (verbatim from the Ahlfeldt toolkit).
data = sort(data);
mat1 = zeros(length(data), numCategories);
mat2 = inf(length(data), numCategories);
 
for i = 1:length(data)
    mat1(i,1) = sum(data(1:i));
    mat2(i,1) = sum((data(1:i) - mean(data(1:i))).^2);
end
 
for j = 2:numCategories
    for i = j:length(data)
        s1 = 0; s2 = 0; v = inf;
        for m = i:-1:j
            s1 = s1 + data(m);
            s2 = s2 + data(m) * data(m);
            if m > 1
                v1 = mat2(m-1, j-1);
            else
                v1 = 0;
            end
            v2 = s2 - (s1 * s1) / (i - m + 1);
            if (v1 + v2) < v
                mat1(i,j) = m;
                mat2(i,j) = v1 + v2;
                v = v1 + v2;
            end
        end
    end
end
 
k = length(data);
breaks = zeros(numCategories, 1);
breaks(end) = data(end);
for j = numCategories-1:-1:1
    id = mat1(k, j+1) - 1;
    breaks(j) = data(id);
    k = id;
end
end
